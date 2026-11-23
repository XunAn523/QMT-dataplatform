"""Crash-retry-safe QMT data-plane stages over the durable local IPC bus."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from time import time_ns
from typing import TYPE_CHECKING, Mapping

from realtime.providers.qmt import normalize_qmt_raw
from realtime.runtime.fact_codec import decode_fact, encode_fact, fact_idempotency_key
from realtime.runtime.ipc import DurableIpcBus, IpcError
from realtime.runtime.derived_offset import JsonDerivedOffsetStore
from realtime.streaming.bars import BarBuilder
from realtime.streaming.catalog import SourceCatalog
from realtime.streaming.contracts import RawGap, RawInput, StreamKind
from realtime.streaming.hub import RealtimeHub
from realtime.streaming.l2_fit import L2Fitter
from realtime.streaming.raw_journal import RawJournal, StoredRawFact



class IpcStageError(RuntimeError):
    """A stage cannot safely commit or forward its next durable input."""


@dataclass(frozen=True)
class StagePumpResult:
    consumed: int
    emitted: int


class QmtSourceIpcPublisher:
    """The sole source-role output; SDK callbacks and test WS use this same boundary."""

    def __init__(self, bus: DurableIpcBus) -> None:
        self._bus = bus

    def publish(self, fact: RawInput | RawGap) -> None:
        if fact.source_id != "qmt":
            raise IpcStageError("QMT source process cannot publish another source")
        self._bus.publish(
            "source-facts",
            encode_fact(fact),
            idempotency_key=fact_idempotency_key(fact),
        )


class RawWalIpcWorker:
    """Append source facts to raw WAL before fan-out to any downstream topic."""

    def __init__(
        self,
        *,
        bus: DurableIpcBus,
        raw_journal: RawJournal,
        allow_async_persistence: bool = False,
    ) -> None:
        if not raw_journal.durable and not allow_async_persistence:
            raise IpcStageError("raw IPC worker requires a durable journal")
        self._bus = bus
        self._journal = raw_journal

    def pump(self, *, max_messages: int) -> StagePumpResult:
        consumed = emitted = 0
        for message in self._bus.read("source-facts", max_messages=max_messages):
            fact = decode_fact(message.payload)
            stored = self._journal.append(fact)
            derived_payload = encode_fact(fact)
            derived_payload = {
                "journal_sequence": stored.journal_sequence,
                "raw_event_id": stored.event_id,
                "fact": derived_payload,
            }
            public = {
                "event_id": stored.event_id,
                "event_type": stored.event_type,
                "source_id": stored.source_id,
                "stream": StreamKind.RAW.value,
                "published_at_utc_ns": stored.published_at_utc_ns,
                "payload": dict(stored.payload),
            }
            self._bus.publish(
                "derive-facts",
                derived_payload,
                idempotency_key=stored.event_id,
            )
            self._bus.publish(
                "public-raw", public, idempotency_key=stored.event_id
            )
            self._bus.acknowledge(message)
            consumed += 1
            emitted += 2
        return StagePumpResult(consumed, emitted)


class L2IpcWorker:
    def __init__(self, *, bus: DurableIpcBus, fitter: L2Fitter) -> None:
        self._bus = bus
        self._fitter = fitter

    def pump(self, *, max_messages: int) -> StagePumpResult:
        consumed = emitted = 0
        for message in self._bus.read("derive-facts", max_messages=max_messages):
            fact, completion = _decode_derived(message.payload)
            outputs: tuple[tuple[str, Mapping[str, object]], ...]
            if isinstance(fact, RawGap):
                outputs = tuple(("l2.book", item) for item in self._fitter.apply_gap(fact))
                published_at = fact.detected_at_utc_ns
            else:
                result = self._fitter.apply(fact)
                outputs = () if result is None else (("l2.book", result),)
                published_at = fact.received_at_utc_ns
            for event_type, payload in outputs:
                envelope = _public_envelope(
                    source_id=fact.source_id,
                    stream=StreamKind.L2_BOOK,
                    event_type=event_type,
                    payload=payload,
                    published_at_utc_ns=published_at,
                )
                self._bus.publish(
                    "public-l2", envelope, idempotency_key=str(envelope["event_id"])
                )
                emitted += 1
            self._bus.publish(
                "l2-completions",
                completion,
                idempotency_key=str(completion["raw_event_id"]),
            )
            emitted += 1
            self._bus.acknowledge(message)
            consumed += 1
        return StagePumpResult(consumed, emitted)


class BarIpcWorker:
    def __init__(
        self,
        *,
        bus: DurableIpcBus,
        builder: BarBuilder,
        catalog: SourceCatalog,
    ) -> None:
        self._bus = bus
        self._builder = builder
        self._catalog = catalog

    def pump(self, *, max_messages: int) -> StagePumpResult:
        consumed = emitted = 0
        for message in self._bus.read("derive-facts", max_messages=max_messages):
            fact, completion = _decode_derived(message.payload)
            if isinstance(fact, RawGap):
                outputs = self._builder.apply_gap(fact)
                published_at = fact.detected_at_utc_ns
            else:
                capability = self._catalog.require_enabled_feed(
                    fact.source_id, fact.feed_kind
                )
                outputs = self._builder.apply(
                    fact, approved_input_feed=capability.bar_input_feed
                )
                published_at = fact.received_at_utc_ns
            for output in outputs:
                payload = dict(output)
                event_type = str(payload.pop("event_type"))
                envelope = _public_envelope(
                    source_id=fact.source_id,
                    stream=StreamKind.BARS,
                    event_type=event_type,
                    payload=payload,
                    published_at_utc_ns=published_at,
                )
                self._bus.publish(
                    "public-bars", envelope, idempotency_key=str(envelope["event_id"])
                )
                emitted += 1
            self._bus.publish(
                "bar-completions",
                completion,
                idempotency_key=str(completion["raw_event_id"]),
            )
            emitted += 1
            self._bus.acknowledge(message)
            consumed += 1
        return StagePumpResult(consumed, emitted)

    def advance_watermark(self, *, source_id: str, watermark_ns: int) -> int:
        self._catalog.capability(source_id)
        emitted = 0
        for output in self._builder.advance_watermark(
            source_id=source_id, watermark_ns=watermark_ns
        ):
            payload = dict(output)
            event_type = str(payload.pop("event_type"))
            envelope = _public_envelope(
                source_id=source_id,
                stream=StreamKind.BARS,
                event_type=event_type,
                payload=payload,
                published_at_utc_ns=time_ns(),
            )
            self._bus.publish(
                "public-bars", envelope, idempotency_key=str(envelope["event_id"])
            )
            emitted += 1
        return emitted


class CheckpointIpcWorker:
    """Cold-path derive subscriber that exclusively persists L2/bar state."""

    def __init__(
        self,
        *,
        bus: DurableIpcBus,
        fitter: L2Fitter,
        builder: BarBuilder,
        catalog: SourceCatalog,
    ) -> None:
        self._bus = bus
        self._fitter = fitter
        self._builder = builder
        self._catalog = catalog
        self._consumed_total = 0
        self._projected_total = 0
        self._failure_total = 0

    def pump(self, *, max_messages: int) -> StagePumpResult:
        consumed = projected = 0
        for message in self._bus.read("derive-facts", max_messages=max_messages):
            try:
                fact, _ = _decode_derived(message.payload)
                if isinstance(fact, RawGap):
                    projected += len(self._fitter.apply_gap(fact))
                    projected += len(self._builder.apply_gap(fact))
                else:
                    capability = self._catalog.require_enabled_feed(
                        fact.source_id, fact.feed_kind
                    )
                    normalized, gap = normalize_qmt_raw(fact)
                    if gap is not None:
                        projected += len(self._fitter.apply_gap(gap))
                        projected += len(self._builder.apply_gap(gap))
                    else:
                        projected += int(self._fitter.apply(normalized) is not None)
                        projected += len(
                            self._builder.apply(
                                normalized,
                                approved_input_feed=capability.bar_input_feed,
                            )
                        )
                self._bus.acknowledge(message)
            except Exception:
                self._failure_total += 1
                raise
            consumed += 1
        self._consumed_total += consumed
        self._projected_total += projected
        return StagePumpResult(consumed, projected)

    def snapshot(self) -> dict[str, int]:
        topic = next(
            snapshot
            for snapshot in self._bus.snapshots()
            if snapshot.topic == "derive-facts"
        )
        return {
            "consumed_total": self._consumed_total,
            "projected_total": self._projected_total,
            "failure_total": self._failure_total,
            "queue_depth": topic.pending_messages,
            "queue_capacity": topic.capacity,
        }

    def advance_watermark(self, *, source_id: str, watermark_ns: int) -> int:
        self._catalog.capability(source_id)
        return len(
            self._builder.advance_watermark(
                source_id=source_id, watermark_ns=watermark_ns
            )
        )


class GatewayIpcWorker:
    """Move public envelopes into the bounded gateway hub; never writes upstream."""

    _TOPICS = {
        "public-raw": StreamKind.RAW,
        "public-l2": StreamKind.L2_BOOK,
        "public-bars": StreamKind.BARS,
    }

    def __init__(self, *, bus: DurableIpcBus, hub: RealtimeHub) -> None:
        self._bus = bus
        self._hub = hub

    def pump(self, *, max_messages_per_topic: int) -> StagePumpResult:
        consumed = 0
        for topic, expected_stream in self._TOPICS.items():
            for message in self._bus.read(topic, max_messages=max_messages_per_topic):
                envelope = _validate_public_envelope(message.payload, expected_stream)
                self._hub.publish(
                    source_id=str(envelope["source_id"]),
                    stream=expected_stream,
                    event_type=str(envelope["event_type"]),
                    payload=envelope["payload"],
                    published_at_utc_ns=int(envelope["published_at_utc_ns"]),
                    event_id=str(envelope["event_id"]),
                )
                self._bus.acknowledge(message)
                consumed += 1
        return StagePumpResult(consumed, consumed)




def _public_envelope(
    *,
    source_id: str,
    stream: StreamKind,
    event_type: str,
    payload: Mapping[str, object],
    published_at_utc_ns: int,
) -> dict[str, object]:
    identity = {
        "source_id": source_id,
        "stream": stream.value,
        "event_type": event_type,
        "payload": dict(payload),
    }
    encoded = json.dumps(
        identity,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    prefix = "l2" if stream is StreamKind.L2_BOOK else "bar"
    return {
        **identity,
        "event_id": f"{prefix}-{hashlib.sha256(encoded).hexdigest()}",
        "published_at_utc_ns": published_at_utc_ns,
    }


def _validate_public_envelope(
    value: Mapping[str, object], expected_stream: StreamKind
) -> Mapping[str, object]:
    required = {
        "event_id",
        "event_type",
        "source_id",
        "stream",
        "published_at_utc_ns",
        "payload",
    }
    if (
        set(value) != required
        or value.get("stream") != expected_stream.value
        or not isinstance(value.get("event_id"), str)
        or not isinstance(value.get("event_type"), str)
        or not isinstance(value.get("source_id"), str)
        or not isinstance(value.get("published_at_utc_ns"), int)
        or not isinstance(value.get("payload"), dict)
    ):
        raise IpcError("public IPC envelope is invalid")
    return value


def _decode_derived(
    value: Mapping[str, object],
) -> tuple[RawInput | RawGap, dict[str, object]]:
    if set(value) != {"journal_sequence", "raw_event_id", "fact"}:
        raise IpcStageError("derived IPC input envelope is invalid")
    sequence = value.get("journal_sequence")
    event_id = value.get("raw_event_id")
    fact = value.get("fact")
    if (
        not isinstance(sequence, int)
        or isinstance(sequence, bool)
        or sequence <= 0
        or not isinstance(event_id, str)
        or not event_id.startswith("raw-")
        or not isinstance(fact, dict)
    ):
        raise IpcStageError("derived IPC input identity is invalid")
    return decode_fact(fact), {"journal_sequence": sequence, "raw_event_id": event_id}


def _completion_identity(value: Mapping[str, object]) -> tuple[int, str]:
    if set(value) != {"journal_sequence", "raw_event_id"}:
        raise IpcStageError("derived completion field set is invalid")
    sequence = value.get("journal_sequence")
    event_id = value.get("raw_event_id")
    if (
        not isinstance(sequence, int)
        or isinstance(sequence, bool)
        or sequence <= 0
        or not isinstance(event_id, str)
        or not event_id.startswith("raw-")
    ):
        raise IpcStageError("derived completion identity is invalid")
    return sequence, event_id


__all__ = [
    "BarIpcWorker",
    "ArchiveIpcWorker",
    "CheckpointIpcWorker",
    "GatewayIpcWorker",
    "IpcStageError",
    "L2IpcWorker",
    "QmtSourceIpcPublisher",
    "RawWalIpcWorker",
    "StagePumpResult",
]
