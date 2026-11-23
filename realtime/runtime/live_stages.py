"""QMT raw, fit, persistence, and gateway stages over the live transport."""

from __future__ import annotations

import hashlib
from collections import deque
from bisect import bisect_left
from realtime.runtime.latency_attribution import current_probe
from dataclasses import dataclass
from time import get_clock_info, monotonic, perf_counter_ns, thread_time_ns, time_ns
from typing import Callable, Mapping

from realtime.providers.qmt import normalize_qmt_raw
from realtime.runtime.derived_offset import JsonDerivedOffsetStore
from realtime.runtime.fact_codec import decode_live_fact, encode_live_fact
from realtime.runtime.ipc_stages import (
    StagePumpResult,
    _validate_public_envelope,
)
from realtime.runtime.public_live_codec import (
    decode_public_live_envelope,
    encode_public_live_envelope,
)
from realtime.runtime.zmq_live_bus import LiveMessage, ZmqLivePublisher, ZmqLiveSubscriber
from realtime.streaming.bars import BarBuilder
from realtime.streaming.catalog import SourceCatalog
from realtime.streaming.contracts import FeedKind, RawGap, RawInput, StreamKind
from realtime.streaming.hub import RealtimeHub
from realtime.streaming.l2_fit import L2Fitter
from realtime.runtime.qmt_pipeline import qmt_stored_fact_to_raw
from realtime.runtime.worker_latency import WorkerLatencyProbe
from realtime.streaming.raw_journal import (
    RawJournal,
    StoredRawFact,
    project_raw_fact,  # noqa: F401 - stable monkeypatch seam for isolation tests
    raw_fact_event_id,
    raw_wal_record_size_bound,
)


class LiveStageError(RuntimeError):
    """A live stage received an invalid source fact or publication failed."""


RAW_TOPIC_PREFIX = "raw.qmt."
PUBLIC_L2_TOPIC = "public.l2"
PUBLIC_BAR_TOPIC = "public.bars"
CHECKPOINT_RAW_TOPIC = "checkpoint.raw"
CHECKPOINT_MAX_JSON_PAYLOAD_BYTES = 2_097_152


@dataclass(frozen=True)
class CheckpointLiveSnapshot:
    consumed_total: int
    projected_total: int
    failure_total: int
    transport_gap_total: int
    transport_received_total: int
    journal_watermark: int
    wal_replayed_total: int
    reconciliation_deferred_total: int


class QmtSourceLivePublisher:
    """Publish original QMT facts directly without persistence acknowledgement."""

    source_id = "qmt"

    def __init__(self, publisher: ZmqLivePublisher, *, shard_count: int = 1) -> None:
        if shard_count <= 0:
            raise LiveStageError("QMT live source shard count must be positive")
        self._publisher = publisher
        self._shard_count = shard_count
        self._transport_sequences: dict[str, int] = {}
        from realtime.runtime.private_source_timing import from_environment
        self._private_timing=from_environment()

    def publish(self, fact: RawInput | RawGap) -> bool:
        if fact.source_id != "qmt":
            raise LiveStageError("QMT live source cannot publish another source")
        shard = (
            "all"
            if isinstance(fact, RawGap) and fact.symbol is None
            else f"s{stable_symbol_shard(fact.symbol, self._shard_count)}"
        )
        topic = f"{RAW_TOPIC_PREFIX}{shard}.{fact.feed_kind.value}"
        sequence = self._transport_sequences.get(topic, 0) + 1
        self._transport_sequences[topic] = sequence
        timing=self._private_timing if not isinstance(fact,RawGap) and fact.feed_kind.value.startswith('l2_') else None
        started=perf_counter_ns() if timing else 0
        cpu=thread_time_ns() if timing else 0
        header, payload = encode_live_fact(fact)
        ticket=None
        if timing:
            try:ticket=timing.begin(fact,started,perf_counter_ns(),cpu,thread_time_ns())
            except Exception:timing.note_failure()  # Never stop an original feed.
        success=False
        try:
            success=self._publisher.try_publish_binary(topic,sequence=sequence,header=header,payload=payload)
            return success
        finally:
            if timing:
                try:timing.finish(ticket,perf_counter_ns(),thread_time_ns(),success)
                except Exception:timing.note_failure()

    def prepare(self, facts: tuple[RawInput | RawGap, ...]) -> dict[str, int | bool]:
        """Prepare every bounded source topic without publishing a frame.

        This is a startup READY operation, not a warm-up data stream.  It does
        not alter transport sequences and therefore cannot conceal the first
        real business event from latency accounting.
        """
        if not isinstance(facts, tuple) or not facts or len(facts) > 10_000:
            raise LiveStageError("QMT live source preparation requires bounded facts")
        topics: set[str] = set()
        wire_bytes = 0
        for fact in facts:
            if fact.source_id != "qmt":
                raise LiveStageError("QMT live source cannot prepare another source")
            shard = (
                "all"
                if isinstance(fact, RawGap) and fact.symbol is None
                else f"s{stable_symbol_shard(fact.symbol, self._shard_count)}"
            )
            topic = f"{RAW_TOPIC_PREFIX}{shard}.{fact.feed_kind.value}"
            if topic in topics:
                continue
            header, payload = encode_live_fact(fact)
            receipt = self._publisher.prepare_binary(
                topic, sequence=1, header=header, payload=payload
            )
            topics.add(topic)
            wire_bytes += int(receipt["wire_bytes"])
        return {
            "prepared": True,
            "topics": len(topics),
            "wire_bytes": wire_bytes,
            "business_state_mutated": False,
        }

    def emit_raw(self, raw: RawInput) -> None:
        if not self.publish(raw):
            raise LiveStageError("QMT live raw transport is full")

    def emit_gap(self, gap: RawGap) -> None:
        if not self.publish(gap):
            raise LiveStageError("QMT live raw transport is full")

    def emit_events(self, events: tuple[RawInput | RawGap, ...]) -> None:
        if not events:
            raise LiveStageError("QMT live source event batch must not be empty")
        for event in events:
            if not self.publish(event):
                raise LiveStageError("QMT live raw transport is full")


class RawLivePersistenceWorker:
    """Cold-path subscriber that may block on disk without blocking live delivery."""

    def __init__(
        self,
        *,
        subscriber: ZmqLiveSubscriber,
        journal: RawJournal,
        checkpoint_publisher: ZmqLivePublisher | None = None,
        checkpoint_heartbeat_seconds: float = 1.0,
        group_commit_enabled: bool = True,
    ) -> None:
        if not journal.durable:
            raise LiveStageError("raw live persistence requires a durable journal")
        if checkpoint_heartbeat_seconds <= 0:
            raise LiveStageError("checkpoint heartbeat interval must be positive")
        if type(group_commit_enabled) is not bool:
            raise LiveStageError('explicit raw commit policy required')
        self._group_commit_enabled = group_commit_enabled
        self._subscriber = subscriber
        self._journal = journal
        self._checkpoint_publisher = checkpoint_publisher
        self._consumed_total = 0
        self._persisted_total = 0
        self._checkpoint_sequence = 0
        self._checkpoint_heartbeat_seconds = checkpoint_heartbeat_seconds
        self._next_checkpoint_heartbeat = monotonic() + checkpoint_heartbeat_seconds
        tail = journal.tail(1)
        self._last_stored = tail[-1] if tail else None
        self._last_durable_sdk_received_at_utc_ns = 0
        self._last_checkpoint_attempt_cursor = self._last_checkpoint_accepted_cursor = 0
        self._checkpoint_publish_duration_ns_max = 0
        self._checkpoint_heartbeat_total = 0
        # Fixed-size, raw-worker-only diagnostics. These are observations, not
        # recovery claims, latency gates, or replacements for historical gaps.
        self._wal_append_attempt_total = 0
        self._wal_append_failure_total = 0
        self._wal_append_duration_ns_total = 0
        self._wal_append_duration_ns_max = 0
        self._checkpoint_publish_failure_total = 0
        self._checkpoint_publish_rejected_total = 0
        self._transport_gaps_by_feed = {feed: 0 for feed in FeedKind}
        self._transport_missing_by_feed = {feed: 0 for feed in FeedKind}
        self._last_transport_gap_detected_at_utc_ns = 0

    def pump(self, *, max_messages: int, timeout_ms: int = 0) -> StagePumpResult:
        if self._group_commit_enabled and callable(getattr(self._journal, 'append_batch', None)):
            return self._pump_groups(max_messages=max_messages, timeout_ms=timeout_ms)
        consumed = persisted = 0
        for message in self._subscriber.poll(
            max_messages=max_messages, timeout_ms=timeout_ms
        ):
            fact = _decode_raw_live_message(message)
            gap = _transport_gap(message, fact)
            if gap is not None:
                self._transport_gaps_by_feed[fact.feed_kind] += 1
                self._transport_missing_by_feed[fact.feed_kind] += (
                    gap.sequence_end - gap.sequence_start + 1
                )
                self._last_transport_gap_detected_at_utc_ns = gap.detected_at_utc_ns
                stored_gap = self._append(gap)
                persisted += 1
                self._publish_checkpoint(stored_gap)
            stored = self._append(fact)
            consumed += 1
            self._consumed_total += 1
            persisted += 1
            self._publish_checkpoint(stored)
        now = monotonic()
        if now >= self._next_checkpoint_heartbeat:
            if self._last_stored is not None:
                self._publish_checkpoint(self._last_stored, force=True)
                self._checkpoint_heartbeat_total += 1
            self._next_checkpoint_heartbeat = now + self._checkpoint_heartbeat_seconds
        return StagePumpResult(consumed, persisted)

    def _pump_groups(self, *, max_messages: int, timeout_ms: int) -> StagePumpResult:
        # No timer waits to fill a group: drain only the already available poll
        # window, with independent record/encoded-byte/source-identity bounds.
        consumed = persisted = group_inputs = group_bytes = 0
        group: list[RawInput | RawGap] = []
        identity = None

        def flush() -> None:
            nonlocal consumed, persisted, group_inputs, group_bytes, identity
            if not group:
                return
            stored = self._append_group(tuple(group))
            # A notification exception must not hide any durably stored suffix.
            consumed += group_inputs
            self._consumed_total += group_inputs
            persisted += len(stored)
            group.clear()
            group_inputs = group_bytes = 0
            identity = None
            for item in stored:
                self._publish_checkpoint(item)

        receive = getattr(self._subscriber, 'iter_poll', self._subscriber.poll)
        incoming = iter(receive(max_messages=max_messages, timeout_ms=timeout_ms))
        while True:
            try:
                message = next(incoming)
            except StopIteration:
                break
            except BaseException:
                flush()
                raise
            try:
                fact = _decode_raw_live_message(message)
                gap = _transport_gap(message, fact)
            except BaseException:
                flush()  # Valid prior frames retain the legacy durable prefix.
                raise
            if gap is not None:
                self._transport_gaps_by_feed[fact.feed_kind] += 1
                self._transport_missing_by_feed[fact.feed_kind] += gap.sequence_end - gap.sequence_start + 1
                self._last_transport_gap_detected_at_utc_ns = gap.detected_at_utc_ns
            facts = (gap, fact) if gap is not None else (fact,)
            incoming_identity = (fact.source_id, fact.source_session_id, fact.source_generation)
            sizes = tuple(raw_wal_record_size_bound(item) for item in facts)
            if sum(sizes) > 4 * 1024 * 1024:
                # Preserve the existing accepted single-frame contract. A
                # large frame uses the old synchronous path, never a larger
                # group or an unbounded accumulation buffer.
                flush()
                for item in facts:
                    stored = self._append(item)
                    persisted += 1
                    if item is fact:
                        consumed += 1
                        self._consumed_total += 1
                    self._publish_checkpoint(stored)
                continue
            if group and (identity != incoming_identity or len(group) + len(facts) > 64
                          or group_bytes + sum(sizes) > 4 * 1024 * 1024):
                flush()
            identity = incoming_identity
            group.extend(facts)
            group_bytes += sum(sizes)
            group_inputs += 1
            if len(group) == 64:
                flush()
        flush()
        now = monotonic()
        if now >= self._next_checkpoint_heartbeat:
            if self._last_stored is not None:
                self._publish_checkpoint(self._last_stored, force=True)
                self._checkpoint_heartbeat_total += 1
            self._next_checkpoint_heartbeat = now + self._checkpoint_heartbeat_seconds
        return StagePumpResult(consumed, persisted)

    def _append_group(self, facts: tuple[RawInput | RawGap, ...]) -> tuple[StoredRawFact, ...]:
        start = perf_counter_ns()
        self._wal_append_attempt_total += len(facts)
        try:
            stored = self._journal.append_batch(facts)
        except Exception:
            self._wal_append_failure_total += 1
            raise
        finally:
            elapsed = perf_counter_ns() - start
            self._wal_append_duration_ns_total += elapsed
            self._wal_append_duration_ns_max = max(self._wal_append_duration_ns_max, elapsed)
        self._persisted_total += len(stored)
        self._last_stored = stored[-1]
        for fact in facts:
            if isinstance(fact, RawInput):
                self._last_durable_sdk_received_at_utc_ns = fact.received_at_utc_ns
        return stored

    def _append(self, fact: RawInput | RawGap) -> StoredRawFact:
        start = perf_counter_ns()
        self._wal_append_attempt_total += 1
        try:
            stored = self._journal.append(fact)
        except Exception:
            self._wal_append_failure_total += 1
            raise
        finally:
            elapsed = perf_counter_ns() - start
            self._wal_append_duration_ns_total += elapsed
            self._wal_append_duration_ns_max = max(self._wal_append_duration_ns_max, elapsed)
        # Account at the durable boundary, even if a later append or checkpoint
        # notification fails. Never advertise the failed fact's cursor.
        self._persisted_total += 1
        self._last_stored = stored
        if isinstance(fact, RawInput):
            self._last_durable_sdk_received_at_utc_ns = fact.received_at_utc_ns
        return stored

    def snapshot(self) -> dict[str, int]:
        transport = self._subscriber.snapshot()
        publisher = (
            self._checkpoint_publisher.snapshot()
            if self._checkpoint_publisher is not None
            else None
        )
        return {
            "snapshot_at_utc_ns": time_ns(),
            "wal_group_commit_enabled": int(self._group_commit_enabled),
            "last_durable_cursor": self._last_stored.journal_sequence if self._last_stored else 0,
            "last_durable_sdk_received_at_utc_ns": self._last_durable_sdk_received_at_utc_ns,
            "last_checkpoint_attempt_cursor": self._last_checkpoint_attempt_cursor,
            "last_checkpoint_accepted_cursor": self._last_checkpoint_accepted_cursor,
            "checkpoint_publish_duration_ns_max": self._checkpoint_publish_duration_ns_max,
            "consumed_total": self._consumed_total,
            "persisted_total": self._persisted_total,
            "journal_watermark": self._journal.journal_high_watermark,
            "input_gap_total": transport.gap_total,
            "input_duplicate_total": transport.duplicate_total,
            "checkpoint_would_block_total": (
                publisher.would_block_total if publisher is not None else 0
            ),
            "checkpoint_heartbeat_total": self._checkpoint_heartbeat_total,
            "wal_append_attempt_total": self._wal_append_attempt_total,
            "wal_append_failure_total": self._wal_append_failure_total,
            "wal_append_duration_ns_total": self._wal_append_duration_ns_total,
            "wal_append_duration_ns_max": self._wal_append_duration_ns_max,
            "checkpoint_publish_failure_total": self._checkpoint_publish_failure_total,
            "checkpoint_publish_rejected_total": self._checkpoint_publish_rejected_total,
            "observed_transport_gap_total": sum(self._transport_gaps_by_feed.values()),
            "observed_transport_missing_frames_total": sum(self._transport_missing_by_feed.values()),
            "last_transport_gap_detected_at_utc_ns": self._last_transport_gap_detected_at_utc_ns,
            **{f"observed_transport_gap_{feed.value}_total": count
               for feed, count in self._transport_gaps_by_feed.items()},
            **{f"observed_transport_missing_frames_{feed.value}_total": count
               for feed, count in self._transport_missing_by_feed.items()},
            **(self._journal.group_commit_metrics()
               if callable(getattr(self._journal, 'group_commit_metrics', None)) else {}),
        }

    def _publish_checkpoint(self, stored: StoredRawFact, *, force: bool = False) -> None:
        if self._checkpoint_publisher is None:
            return
        if not stored.newly_appended and not force:
            return
        self._checkpoint_sequence += 1
        self._last_checkpoint_attempt_cursor = stored.journal_sequence
        started = perf_counter_ns()
        try:
            accepted = self._checkpoint_publisher.try_publish(
                CHECKPOINT_RAW_TOPIC,
                sequence=self._checkpoint_sequence,
                payload=_stored_fact_envelope(stored),
            )
        except Exception:
            self._checkpoint_publish_failure_total += 1
            raise
        finally:
            self._checkpoint_publish_duration_ns_max = max(
                self._checkpoint_publish_duration_ns_max, perf_counter_ns()-started)
        if not accepted:
            self._checkpoint_publish_rejected_total += 1
        else:
            self._last_checkpoint_accepted_cursor = stored.journal_sequence


class L2LiveWorker:
    def __init__(
        self,
        *,
        subscriber: ZmqLiveSubscriber,
        publisher: ZmqLivePublisher,
        fitter: L2Fitter,
        latency_observer: Callable[[Mapping[str, int]], None] | None = None,
        hotpath_probe=None,
    ) -> None:
        self._subscriber = subscriber
        self._publisher = publisher
        self._fitter = fitter
        self._latency_observer = latency_observer
        self._hotpath_probe = hotpath_probe
        self.latency_probe = WorkerLatencyProbe()
        self._cpu_clock_valid = get_clock_info("thread_time").resolution <= 0.000_001
        self._output_sequence = 0
        self._consumed_total = 0
        self._emitted_total = 0
        self._latency = {
            name: _LatencyHistogram()
            for name in (
                "raw_queue_wait",
                "raw_decode",
                "normalize",
                "fit",
                "output_publish",
                "internal_fit_total",
            )
        }
        self._callback_fit_e2e = _ThresholdLatencyCounters()
        self._quality_counts = dict(complete=0, partial=0, quote_calibrated=0,
                                   unmatched_cancel_reference=0, unmatched_trade_reference=0,
                                   book_level_underflow=0, event_time_regression=0)

    def pump(self, *, max_messages: int, timeout_ms: int = 0) -> StagePumpResult:
        consumed = emitted = 0
        receive = getattr(self._subscriber, 'iter_poll', self._subscriber.poll)
        for message in receive(max_messages=max_messages, timeout_ms=timeout_ms):
            cpu_started = thread_time_ns() if self._cpu_clock_valid else 0
            decode_started = perf_counter_ns()
            attribution=current_probe()
            if self._hotpath_probe is not None:
                self._hotpath_probe.begin(message, decode_started)
            fact = _decode_raw_live_message(message)
            decode_finished = perf_counter_ns()
            if self._hotpath_probe is not None and isinstance(fact, RawInput):
                self._hotpath_probe.identity(fact)
                self._hotpath_probe.mark(2, decode_finished)
            gap = _transport_gap(message, fact)
            if gap is not None:
                emitted += self._publish_gap(gap)
            if isinstance(fact, RawGap):
                emitted += self._publish_gap(fact)
            else:
                if fact.feed_kind not in {
                    FeedKind.L2_QUOTE,
                    FeedKind.L2_ORDER,
                    FeedKind.L2_TRANSACTION,
                }:
                    consumed += 1
                    continue
                received_at_mono_ns = fact.metadata.get("received_at_mono_ns")
                queue_timestamp_valid = (
                    isinstance(received_at_mono_ns, int)
                    and not isinstance(received_at_mono_ns, bool)
                    and 0 < received_at_mono_ns <= decode_started
                )
                raw_queue_wait_ns = (
                    decode_started - received_at_mono_ns
                    if queue_timestamp_valid else 0
                )
                normalized, normalization_gap = normalize_qmt_raw(fact)
                normalize_finished = perf_counter_ns()
                if self._hotpath_probe is not None:
                    self._hotpath_probe.mark(3, normalize_finished)
                if normalization_gap is not None:
                    emitted += self._publish_gap(normalization_gap)
                result = self._fitter.apply(normalized)
                fit_finished = perf_counter_ns()
                if self._hotpath_probe is not None:
                    self._hotpath_probe.mark(5, fit_finished)
                published = False
                if result is not None:
                    self._quality_counts['complete' if result.get('quality') == 'COMPLETE' else 'partial'] += 1
                    self._quality_counts['quote_calibrated'] += int(bool(result.get('calibrated_by_quote')))
                    for reason in result.get('quality_reasons', ()):
                        if reason in self._quality_counts and reason not in {'complete', 'partial', 'quote_calibrated'}:
                            self._quality_counts[reason] += 1
                    event_type = "l2.book"
                    published = self._publish(event_type, result, fact.received_at_utc_ns, record_hotpath=True)
                    emitted += int(published)
                publish_finished = perf_counter_ns()
                if self._hotpath_probe is not None:
                    self._hotpath_probe.mark(7, publish_finished)
                cpu_elapsed = thread_time_ns() - cpu_started if self._cpu_clock_valid else 0
                if (
                    isinstance(received_at_mono_ns, int)
                    and not isinstance(received_at_mono_ns, bool)
                    and 0 < received_at_mono_ns <= publish_finished
                ):
                    self._callback_fit_e2e.observe(
                        publish_finished - received_at_mono_ns
                    )
                else:
                    self._callback_fit_e2e.missing_timestamp()
                latency = {
                    "raw_queue_wait_ns": raw_queue_wait_ns,
                    "raw_decode_ns": decode_finished - decode_started,
                    "normalize_ns": normalize_finished - decode_finished,
                    "fit_ns": fit_finished - normalize_finished,
                    "output_publish_ns": publish_finished - fit_finished,
                    "total_ns": publish_finished - decode_started,
                    "fit_send_completed_mono_ns": publish_finished,
                }
                self.latency_probe.observe(
                    latency["total_ns"],
                    identity=fact, stages=latency,
                    thread_cpu_ns=cpu_elapsed, cpu_clock_valid=self._cpu_clock_valid,
                    state_sizes=self._fitter.state_sizes(fact) if latency["total_ns"] >= 1_000_000 else None,
                )
                if attribution is not None:
                    attribution.worker_finished(fact,decode_started,decode_finished,normalize_finished,
                        fit_finished,publish_finished,cpu_elapsed if self._cpu_clock_valid else None)
                for name, key in (
                    ("raw_queue_wait", "raw_queue_wait_ns"),
                    ("raw_decode", "raw_decode_ns"),
                    ("normalize", "normalize_ns"),
                    ("fit", "fit_ns"),
                    ("output_publish", "output_publish_ns"),
                    ("internal_fit_total", "total_ns"),
                ):
                    if name == "raw_queue_wait" and not queue_timestamp_valid:
                        continue
                    self._latency[name].observe(latency[key])
                if self._latency_observer is not None:
                    self._latency_observer(
                        latency
                    )
                if self._hotpath_probe is not None:
                    self._hotpath_probe.finish(
                        "emitted" if published else "publish_rejected" if result is not None else "no_output"
                    )
            consumed += 1
        self._consumed_total += consumed
        self._emitted_total += emitted
        return StagePumpResult(consumed, emitted)

    def snapshot(self) -> dict[str, int]:
        input_transport = self._subscriber.snapshot()
        output_transport = self._publisher.snapshot()
        metrics = {
            "consumed_total": self._consumed_total,
            "emitted_total": self._emitted_total,
            "input_gap_total": input_transport.gap_total,
            "input_duplicate_total": input_transport.duplicate_total,
            "output_would_block_total": output_transport.would_block_total,
        }
        for name, histogram in self._latency.items():
            summary = histogram.summary()
            for statistic, value in summary.items():
                metrics[f"{name}_latency_{statistic}"] = value
        metrics.update(self._callback_fit_e2e.snapshot())
        metrics.update(self.latency_probe.snapshot())
        metrics.update({f'fit_quality_{name}_total': value for name, value in self._quality_counts.items()})
        return metrics

    def _publish_gap(self, gap: RawGap) -> int:
        outputs = self._fitter.apply_gap(gap)
        emitted = 0
        for output in outputs:
            emitted += int(
                self._publish(
                    "l2.book",
                    {**output, **_transport_gap_evidence(gap)},
                    gap.detected_at_utc_ns,
                )
            )
        return emitted

    def _publish(self, event_type: str, payload: object, published_at: int, *, record_hotpath=False) -> bool:
        if not isinstance(payload, dict):
            payload = dict(payload)  # type: ignore[arg-type]
        header, encoded_payload = encode_public_live_envelope(
            source_id="qmt",
            stream=StreamKind.L2_BOOK.value,
            event_type=event_type,
            payload=payload,
            published_at_utc_ns=published_at,
        )
        self._output_sequence += 1
        if self._hotpath_probe is not None:
            self._hotpath_probe.mark(6)
            if record_hotpath:
                self._hotpath_probe.record_output(self._output_sequence,payload)
        return self._publisher.try_publish_binary(
            PUBLIC_L2_TOPIC,
            sequence=self._output_sequence,
            header=header,
            payload=encoded_payload,
        )


class BarLiveWorker:
    def __init__(
        self,
        *,
        subscriber: ZmqLiveSubscriber,
        publisher: ZmqLivePublisher,
        builder: BarBuilder,
        catalog: SourceCatalog,
    ) -> None:
        self._subscriber = subscriber
        self._publisher = publisher
        self._builder = builder
        self._catalog = catalog
        self._output_sequence = 0
        self._consumed_total = 0
        self._emitted_total = 0

    def pump(self, *, max_messages: int, timeout_ms: int = 0) -> StagePumpResult:
        consumed = emitted = 0
        for message in self._subscriber.poll(
            max_messages=max_messages, timeout_ms=timeout_ms
        ):
            fact = _decode_raw_live_message(message)
            gap = _transport_gap(message, fact)
            if gap is not None:
                emitted += self._publish_outputs(
                    _annotate_gap_outputs(self._builder.apply_gap(gap), gap),
                    gap.detected_at_utc_ns,
                )
            if isinstance(fact, RawGap):
                outputs = _annotate_gap_outputs(self._builder.apply_gap(fact), fact)
                published_at = fact.detected_at_utc_ns
            else:
                capability = self._catalog.require_enabled_feed(
                    fact.source_id, fact.feed_kind
                )
                if fact.feed_kind is not capability.bar_input_feed:
                    outputs = ()
                else:
                    normalized, normalization_gap = normalize_qmt_raw(fact)
                    if normalization_gap is not None:
                        emitted += self._publish_outputs(
                            self._builder.apply_gap(normalization_gap),
                            normalization_gap.detected_at_utc_ns,
                        )
                    outputs = self._builder.apply(
                        normalized, approved_input_feed=capability.bar_input_feed
                    )
                published_at = fact.received_at_utc_ns
            emitted += self._publish_outputs(outputs, published_at)
            consumed += 1
        self._consumed_total += consumed
        self._emitted_total += emitted
        return StagePumpResult(consumed, emitted)

    def snapshot(self) -> dict[str, int]:
        input_transport = self._subscriber.snapshot()
        output_transport = self._publisher.snapshot()
        return {
            "consumed_total": self._consumed_total,
            "emitted_total": self._emitted_total,
            "input_gap_total": input_transport.gap_total,
            "input_duplicate_total": input_transport.duplicate_total,
            "output_would_block_total": output_transport.would_block_total,
        }

    def advance_watermark(self, *, source_id: str, watermark_ns: int) -> int:
        self._catalog.capability(source_id)
        return self._publish_outputs(
            self._builder.advance_watermark(source_id=source_id, watermark_ns=watermark_ns),
            time_ns(),
        )

    def _publish_outputs(self, outputs: tuple[dict[str, object], ...], published_at: int) -> int:
        emitted = 0
        for output in outputs:
            payload = dict(output)
            event_type = str(payload.pop("event_type"))
            header, encoded_payload = encode_public_live_envelope(
                source_id="qmt",
                stream=StreamKind.BARS.value,
                event_type=event_type,
                payload=payload,
                published_at_utc_ns=published_at,
            )
            self._output_sequence += 1
            if self._publisher.try_publish_binary(
                PUBLIC_BAR_TOPIC,
                sequence=self._output_sequence,
                header=header,
                payload=encoded_payload,
            ):
                emitted += 1
        return emitted


class CheckpointLiveWorker:
    """Cold path that checkpoints every contiguous, fsynced raw WAL fact."""

    def __init__(
        self,
        *,
        subscriber: ZmqLiveSubscriber,
        fitter: L2Fitter,
        builder: BarBuilder,
        catalog: SourceCatalog,
        journal: RawJournal | Callable[[], RawJournal],
        offset_store: JsonDerivedOffsetStore,
        reconcile_interval_seconds: float | None = 1.0,
        fact_predicate: Callable[[RawInput | RawGap], bool] | None = None,
    ) -> None:
        self._subscriber = subscriber
        self._fitter = fitter
        self._builder = builder
        self._catalog = catalog
        if reconcile_interval_seconds is not None and reconcile_interval_seconds <= 0:
            raise LiveStageError("checkpoint reconcile interval must be positive")
        self._journal = journal
        self._offset_store = offset_store
        self._fact_predicate = fact_predicate
        self._reconcile_interval_seconds = reconcile_interval_seconds
        self._next_reconcile = (
            monotonic() + reconcile_interval_seconds
            if reconcile_interval_seconds is not None
            else None
        )
        self._consumed_total = 0
        self._projected_total = 0
        self._failure_total = 0
        self._wal_replayed_total = 0
        self._reconciliation_deferred_total = 0

    def recover_from_wal(self) -> StagePumpResult:
        """Synchronously close every WAL gap before the role can report READY."""
        journal = self._journal() if callable(self._journal) else self._journal
        facts = journal.all_facts()
        offset = self._offset_store.offset.journal_sequence
        pending = tuple(item for item in facts if item.journal_sequence > offset)
        previous = offset
        projected = 0
        for stored in pending:
            if stored.journal_sequence != previous + 1:
                raise LiveStageError("checkpoint WAL recovery is not contiguous")
            projected += self._apply_stored(stored)
            previous = stored.journal_sequence
        if pending:
            self._fitter.persist_all_checkpoints()
            self._builder.persist_all_checkpoints()
            self._offset_store.advance_recovery(pending[-1], journal=journal)
        self._fitter.enable_checkpoint_writes()
        self._builder.enable_checkpoint_writes()
        self._wal_replayed_total += len(pending)
        self._projected_total += projected
        return StagePumpResult(len(pending), projected)

    def pump(self, *, max_messages: int, timeout_ms: int = 0) -> StagePumpResult:
        consumed = projected = 0
        messages = self._subscriber.poll(
            max_messages=max_messages, timeout_ms=timeout_ms
        )
        batch_start = self._offset_store.offset.journal_sequence
        previous = batch_start
        last_stored: StoredRawFact | None = None
        self._fitter.disable_checkpoint_writes()
        self._builder.disable_checkpoint_writes()
        try:
            for message in messages:
                stored = _stored_fact_from_message(message)
                current = self._offset_store.offset
                if stored.journal_sequence <= current.journal_sequence:
                    if (
                        stored.journal_sequence == current.journal_sequence
                        and stored.event_id != current.event_id
                    ):
                        raise LiveStageError("checkpoint watermark identity conflicts")
                    consumed += 1
                    continue
                if stored.journal_sequence <= previous:
                    if (
                        last_stored is not None
                        and stored.journal_sequence == last_stored.journal_sequence
                        and stored.event_id != last_stored.event_id
                    ):
                        raise LiveStageError("checkpoint batch identity conflicts")
                    consumed += 1
                    continue
                if stored.journal_sequence != previous + 1:
                    recovery = self.recover_from_wal()
                    projected += recovery.emitted
                    current = self._offset_store.offset
                    batch_start = current.journal_sequence
                    previous = batch_start
                    last_stored = None
                    self._fitter.disable_checkpoint_writes()
                    self._builder.disable_checkpoint_writes()
                if stored.journal_sequence > current.journal_sequence:
                    # A read-only view may observe only the contiguous prefix
                    # while another partition is being appended.  Never jump
                    # over that durable gap; a later raw heartbeat retries it.
                    if stored.journal_sequence != previous + 1:
                        self._reconciliation_deferred_total += 1
                        consumed += 1
                        continue
                    projected += self._apply_stored(stored)
                    previous = stored.journal_sequence
                    last_stored = stored
                consumed += 1
            if last_stored is not None:
                self._fitter.persist_dirty_checkpoints()
                self._builder.persist_dirty_checkpoints()
                self._offset_store.advance_verified_batch(
                    last_stored,
                    expected_previous_sequence=batch_start,
                )
        except Exception:
            self._failure_total += 1
            raise
        finally:
            self._fitter.enable_checkpoint_writes()
            self._builder.enable_checkpoint_writes()
        if self._next_reconcile is not None and monotonic() >= self._next_reconcile:
            recovery = self.recover_from_wal()
            projected += recovery.emitted
            assert self._reconcile_interval_seconds is not None
            self._next_reconcile = monotonic() + self._reconcile_interval_seconds
        self._consumed_total += consumed
        self._projected_total += projected
        return StagePumpResult(consumed, projected)

    def snapshot(self) -> CheckpointLiveSnapshot:
        transport = self._subscriber.snapshot()
        return CheckpointLiveSnapshot(
            consumed_total=self._consumed_total,
            projected_total=self._projected_total,
            failure_total=self._failure_total,
            transport_gap_total=transport.gap_total,
            transport_received_total=transport.received_total,
            journal_watermark=self._offset_store.offset.journal_sequence,
            wal_replayed_total=self._wal_replayed_total,
            reconciliation_deferred_total=self._reconciliation_deferred_total,
        )

    def advance_watermark(self, *, source_id: str, watermark_ns: int) -> int:
        self._catalog.capability(source_id)
        return len(
            self._builder.advance_watermark(
                source_id=source_id, watermark_ns=watermark_ns
            )
        )

    def _apply_gap(self, gap: RawGap) -> int:
        return len(self._fitter.apply_gap(gap)) + len(self._builder.apply_gap(gap))

    def _apply_stored(self, stored: StoredRawFact) -> int:
        fact = qmt_stored_fact_to_raw(stored)
        if self._fact_predicate is not None and not self._fact_predicate(fact):
            return 0
        if isinstance(fact, RawGap):
            return self._apply_gap(fact)
        capability = self._catalog.require_enabled_feed(fact.source_id, fact.feed_kind)
        normalized, normalization_gap = normalize_qmt_raw(fact)
        if normalization_gap is not None:
            return self._apply_gap(normalization_gap)
        projected = int(self._fitter.apply(normalized) is not None)
        if normalized.feed_kind is capability.bar_input_feed:
            projected += len(
                self._builder.apply(
                    normalized,
                    approved_input_feed=capability.bar_input_feed,
                )
            )
        return projected


class GatewayLiveWorker:
    """Publish live raw and fitted envelopes into isolated WS mailboxes."""

    def __init__(self, *, subscriber: ZmqLiveSubscriber, hub: RealtimeHub, book_hotpath_probe=None) -> None:
        self._subscriber = subscriber
        self._hub = hub
        self._book_hotpath_probe = book_hotpath_probe
        self._seen_event_ids: set[str] = set()
        self._seen_order: deque[str] = deque()
        self._seen_capacity = 65_536
        self._consumed_total = 0
        self._emitted_total = 0

    def pump(self, *, max_messages: int, timeout_ms: int = 0) -> StagePumpResult:
        consumed = emitted = 0
        for message in self._subscriber.poll(
            max_messages=max_messages, timeout_ms=timeout_ms
        ):
            if message.topic.startswith(RAW_TOPIC_PREFIX):
                fact = _decode_raw_live_message(message)
                gap = _transport_gap(message, fact)
                if gap is not None:
                    self._publish_raw(gap)
                    emitted += 1
                self._publish_raw(fact)
                emitted += 1
            else:
                expected = (
                    StreamKind.L2_BOOK
                    if message.topic == PUBLIC_L2_TOPIC
                    else StreamKind.BARS
                )
                envelope = _validate_public_envelope(
                    _decode_public_live_message(message), expected
                )
                event_id = str(envelope["event_id"])
                if event_id in self._seen_event_ids:
                    consumed += 1
                    continue
                self._remember(event_id)
                if expected is StreamKind.L2_BOOK and self._book_hotpath_probe is not None:
                    self._book_hotpath_probe.received(envelope, message)
                self._hub.publish(
                    source_id=str(envelope["source_id"]),
                    stream=expected,
                    event_type=str(envelope["event_type"]),
                    payload=envelope["payload"],
                    published_at_utc_ns=int(envelope["published_at_utc_ns"]),
                    event_id=event_id,
                )
                emitted += 1
            consumed += 1
        self._consumed_total += consumed
        self._emitted_total += emitted
        return StagePumpResult(consumed, emitted)

    def snapshot(self) -> dict[str, int]:
        transport = self._subscriber.snapshot()
        return {
            "consumed_total": self._consumed_total,
            "emitted_total": self._emitted_total,
            "input_gap_total": transport.gap_total,
            "input_duplicate_total": transport.duplicate_total,
            "producer_state_count": transport.producer_state_count,
            **self._hub.snapshot(),
        }

    def _remember(self, event_id: str) -> None:
        if len(self._seen_order) >= self._seen_capacity:
            evicted = self._seen_order.popleft()
            self._seen_event_ids.remove(evicted)
        self._seen_order.append(event_id)
        self._seen_event_ids.add(event_id)

    def _publish_raw(self, fact: RawInput | RawGap) -> None:
        event_type = "raw.gap" if isinstance(fact, RawGap) else "raw.frame"
        payload = (
            fact.raw_message()
            if isinstance(fact, RawGap)
            else fact.raw_header_message()
        )
        published_at_utc_ns = (
            fact.detected_at_utc_ns if isinstance(fact, RawGap) else fact.received_at_utc_ns
        )
        self._hub.publish(
            source_id=fact.source_id,
            stream=StreamKind.RAW,
            event_type=event_type,
            payload=payload,
            published_at_utc_ns=published_at_utc_ns,
            event_id=raw_fact_event_id(fact),
            binary_payload=None if isinstance(fact, RawGap) else fact.raw_payload,
        )


class _ThresholdLatencyCounters:
    """Fixed-cost callback-to-fit window gates, independent of lifetime max."""

    def __init__(self) -> None:
        self.samples_total = 0
        self.over_500us_total = 0
        self.over_1ms_total = 0
        self.over_2ms_total = 0
        self.timestamp_missing_total = 0

    def observe(self, value_ns: int) -> None:
        if value_ns < 0:
            raise ValueError("callback-to-fit latency must be non-negative")
        self.samples_total += 1
        self.over_500us_total += int(value_ns > 500_000)
        self.over_1ms_total += int(value_ns > 1_000_000)
        self.over_2ms_total += int(value_ns > 2_000_000)

    def missing_timestamp(self) -> None:
        self.timestamp_missing_total += 1

    def snapshot(self) -> dict[str, int]:
        return {
            "callback_fit_e2e_samples_total": self.samples_total,
            "callback_fit_e2e_over_500us_total": self.over_500us_total,
            "callback_fit_e2e_over_1ms_total": self.over_1ms_total,
            "callback_fit_e2e_over_2ms_total": self.over_2ms_total,
            "callback_fit_e2e_timestamp_missing_total": self.timestamp_missing_total,
        }


class _LatencyHistogram:
    """Fixed-memory latency distribution used directly by hot workers.

    Bounds deliberately stay static and low-cardinality.  Reporting reads integer
    counters only; it never retains individual observations or symbol labels.
    """

    _BOUNDS = (
        10_000,
        20_000,
        30_000,
        50_000,
        75_000,
        100_000,
        150_000,
        200_000,
        250_000,
        350_000,
        500_000,
        750_000,
        1_000_000,
        1_500_000,
        2_000_000,
        5_000_000,
        10_000_000,
        50_000_000,
    )
    VERSION = 2

    def __init__(self) -> None:
        self._counts = [0] * (len(self._BOUNDS) + 1)
        self._total = 0
        self._maximum = 0

    def observe(self, value_ns: int) -> None:
        if value_ns < 0:
            raise ValueError("latency observation must be non-negative")
        self._total += 1
        self._maximum = max(self._maximum, value_ns)
        # bisect_left preserves inclusive upper bounds exactly, including an
        # observation equal to 1 ms. Search in C instead of six Python loops per
        # L2 event. No bucket/version/threshold or reporting change.
        self._counts[bisect_left(self._BOUNDS, value_ns)] += 1

    def percentile_upper_bound(self, numerator: int, denominator: int = 100) -> int:
        if denominator <= 0 or numerator <= 0 or numerator > denominator:
            raise ValueError("latency percentile must be within (0, 1]")
        if self._total == 0:
            return 0
        target = max(
            1,
            (self._total * numerator + denominator - 1) // denominator,
        )
        seen = 0
        for index, count in enumerate(self._counts):
            seen += count
            if seen >= target:
                return (
                    self._BOUNDS[index]
                    if index < len(self._BOUNDS)
                    else self._BOUNDS[-1] + 1
                )
        return self._BOUNDS[-1] + 1

    def p99_upper_bound(self) -> int:
        """Backward-compatible accessor retained for existing callers."""
        return self.percentile_upper_bound(99)

    def summary(self) -> dict[str, int]:
        return {
            "p50_ns": self.percentile_upper_bound(50),
            "p95_ns": self.percentile_upper_bound(95),
            "p99_ns": self.percentile_upper_bound(99),
            "p999_ns": self.percentile_upper_bound(999, 1_000),
            "max_ns": self._maximum,
            "samples_total": self._total,
            "histogram_version": self.VERSION,
        }

def _transport_gap(message: LiveMessage, current: RawInput | RawGap) -> RawGap | None:
    if message.gap_start is None or message.gap_end is None:
        return None
    if isinstance(current, RawGap):
        source_sequence = current.source_sequence_start
        session = current.source_session_id
        generation = current.source_generation
        feed = current.feed_kind
    else:
        source_sequence = current.source_sequence
        session = current.source_session_id
        generation = current.source_generation
        feed = current.feed_kind
    lost = message.gap_end - message.gap_start + 1
    return RawGap(
        source_id="qmt",
        source_session_id=session,
        source_generation=generation,
        feed_kind=feed,
        symbol=None,
        source_sequence_start=max(1, source_sequence - lost),
        source_sequence_end=max(1, source_sequence - 1),
        sequence_start=message.gap_start,
        sequence_end=message.gap_end,
        reason="live_transport_gap",
        detected_at_utc_ns=time_ns(),
        transport_topic=message.topic,
        producer_replica_id=message.producer_replica_id,
        producer_boot_epoch=message.producer_boot_epoch,
    )


def _decode_raw_live_message(message: LiveMessage) -> RawInput | RawGap:
    if message.binary_header is None or message.binary_payload is None:
        raise LiveStageError("raw live message is not binary multipart")
    return decode_live_fact(message.binary_header, message.binary_payload)


def _decode_public_live_message(message: LiveMessage) -> Mapping[str, object]:
    """Decode the binary production wire while accepting old JSON during rollout."""
    if message.binary_header is None and message.binary_payload is None:
        return message.payload
    if message.binary_header is None or message.binary_payload is None:
        raise LiveStageError("derived live binary frame is incomplete")
    return decode_public_live_envelope(message.binary_header, message.binary_payload)


def _stored_fact_envelope(stored: StoredRawFact) -> dict[str, object]:
    return {
        "journal_sequence": stored.journal_sequence,
        "event_id": stored.event_id,
        "source_id": stored.source_id,
        "event_type": stored.event_type,
        "published_at_utc_ns": stored.published_at_utc_ns,
        "payload": dict(stored.payload),
    }


def _stored_fact_from_message(message: LiveMessage) -> StoredRawFact:
    value = message.payload
    required = {
        "journal_sequence",
        "event_id",
        "source_id",
        "event_type",
        "published_at_utc_ns",
        "payload",
    }
    sequence = value.get("journal_sequence")
    event_id = value.get("event_id")
    if (
        message.topic != CHECKPOINT_RAW_TOPIC
        or set(value) != required
        or not isinstance(sequence, int)
        or isinstance(sequence, bool)
        or sequence <= 0
        or not isinstance(event_id, str)
        or not event_id.startswith("raw-")
        or value.get("source_id") != "qmt"
        or value.get("event_type") not in {"raw.frame", "raw.gap"}
        or not isinstance(value.get("published_at_utc_ns"), int)
        or not isinstance(value.get("payload"), dict)
    ):
        raise LiveStageError("checkpoint live WAL envelope is invalid")
    return StoredRawFact(
        journal_sequence=sequence,
        event_id=event_id,
        source_id="qmt",
        event_type=str(value["event_type"]),
        published_at_utc_ns=int(value["published_at_utc_ns"]),
        payload=value["payload"],  # type: ignore[arg-type]
    )


def _transport_gap_evidence(gap: RawGap) -> dict[str, object]:
    if gap.transport_topic is None:
        return {}
    return {
        "transport_topic": gap.transport_topic,
        "producer_replica_id": gap.producer_replica_id,
        "producer_boot_epoch": gap.producer_boot_epoch,
    }


def _annotate_gap_outputs(
    outputs: tuple[dict[str, object], ...], gap: RawGap
) -> tuple[dict[str, object], ...]:
    evidence = _transport_gap_evidence(gap)
    if not evidence:
        return outputs
    return tuple({**output, **evidence} for output in outputs)


def stable_symbol_shard(symbol: str | None, shard_count: int) -> int:
    if shard_count <= 0:
        raise LiveStageError("live stage shard count must be positive")
    if shard_count == 1 or not symbol:
        return 0
    digest = hashlib.blake2b(symbol.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big") % shard_count


__all__ = [
    "BarLiveWorker",
    "CHECKPOINT_RAW_TOPIC",
    "CHECKPOINT_MAX_JSON_PAYLOAD_BYTES",
    "CheckpointLiveSnapshot",
    "CheckpointLiveWorker",
    "GatewayLiveWorker",
    "L2LiveWorker",
    "LiveStageError",
    "QmtSourceLivePublisher",
    "RawLivePersistenceWorker",
    "stable_symbol_shard",
]
