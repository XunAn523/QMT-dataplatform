"""QMT-only runtime composition from four-lane ingress to durable derived streams."""

from __future__ import annotations

import base64
import binascii
from dataclasses import dataclass
from enum import StrEnum
from hashlib import sha256
from pathlib import Path
from threading import Event, Lock, Thread
from time import monotonic, monotonic_ns, sleep, time_ns
from typing import Literal, Mapping

from fastapi import FastAPI

from realtime.fast_ingress.python.callback_freezer import (
    FourLaneIngress,
    FreezeTimestamp,
    FrozenRawCallbackPort,
    FrozenRawFrame,
    FrozenRawGap,
    PublishDisposition,
    SequenceAssignmentMode,
)
from realtime.providers.qmt import (
    QmtCallbackAdapter,
    QmtNormalizationError,
    QmtOwnerActivation,
    QmtRawFactBridge,
    QmtSdkOwner,
    normalize_qmt_callback,
)
from realtime.providers.qmt.raw_fact_bridge import FEED_TO_LEGACY_LANE
from realtime.providers.sdk_client import (
    SdkSessionDescriptor,
    SdkSubscription,
    SourceSdkClient,
)
from realtime.providers.ws_test_source import WsTestSourceRegistry
from realtime.runtime.derived_offset import JsonDerivedOffsetStore
from realtime.runtime.async_persistence import (
    AsyncCheckpointStore,
    AsyncDerivedOffsetStore,
    AsyncRawJournal,
)
from realtime.runtime.bar_watermark import BarWatermarkScheduler
from realtime.fast_ingress.python.live_ring import SpscLiveRing
from realtime.streaming import (
    FeedKind,
    JsonBarCheckpointStore,
    JsonL2CheckpointStore,
    JsonlRawWal,
    RawGap,
    RawInput,
    RealtimeService,
    SourceCatalog,
    StoredRawFact,
    TradingSessionCalendar,
)
from realtime.ws_gateway import PublicWsSecurityPolicy, create_app
from realtime.poller_owner.runtime_mode import RuntimeMode


LEGACY_LANE_TO_FEED = {lane: feed for feed, lane in FEED_TO_LEGACY_LANE.items()}


class QmtPipelineError(RuntimeError):
    """A QMT runtime component cannot preserve ordering or source evidence."""


class SystemTimestampPort:
    def capture(self) -> FreezeTimestamp:
        return FreezeTimestamp(mono_ns=monotonic_ns(), utc_ns=time_ns())


@dataclass(frozen=True)
class QmtIngressSnapshot:
    frame_depth_by_lane: Mapping[str, int]
    gap_depth: int
    ordered_depth: int
    full_rejection_total: int


class OrderedQmtIngress:
    """Four bounded frame lanes plus one GAP lane with a shared publication order."""

    def __init__(
        self,
        *,
        capacity_by_lane: Mapping[str, int],
        gap_capacity: int,
    ) -> None:
        if set(capacity_by_lane) != set(LEGACY_LANE_TO_FEED):
            raise QmtPipelineError("QMT ingress requires exactly four lane capacities")
        if any(value <= 0 for value in capacity_by_lane.values()) or gap_capacity <= 0:
            raise QmtPipelineError("QMT ingress capacities must be positive")
        self._capacity_by_lane = dict(capacity_by_lane)
        self._gap_capacity = gap_capacity
        total_capacity = sum(capacity_by_lane.values()) + gap_capacity
        ring_capacity = 1 << (total_capacity - 1).bit_length()
        self._ordered = SpscLiveRing[FrozenRawFrame | FrozenRawGap](ring_capacity)
        self._published_by_lane = {lane: 0 for lane in LEGACY_LANE_TO_FEED}
        self._consumed_by_lane = {lane: 0 for lane in LEGACY_LANE_TO_FEED}
        self._published_gaps = 0
        self._consumed_gaps = 0
        self._full_rejection_total = 0

    def try_publish(self, frame: FrozenRawFrame) -> PublishDisposition:
        lane = frame.lane
        depth = self._published_by_lane[lane] - self._consumed_by_lane[lane]
        if depth >= self._capacity_by_lane[lane] or not self._ordered.try_publish(
            frame, sequence=frame.callback_seq
        ):
            self._full_rejection_total += 1
            return PublishDisposition.FULL
        self._published_by_lane[lane] += 1
        return PublishDisposition.PUBLISHED

    def try_publish_gap(self, gap: FrozenRawGap) -> PublishDisposition:
        depth = self._published_gaps - self._consumed_gaps
        sequence = int(gap.document["callback_seq_start"])
        if depth >= self._gap_capacity or not self._ordered.try_publish(
            gap, sequence=sequence
        ):
            self._full_rejection_total += 1
            return PublishDisposition.FULL
        self._published_gaps += 1
        return PublishDisposition.PUBLISHED

    def peek(self) -> FrozenRawFrame | FrozenRawGap | None:
        return self._ordered.try_peek()

    def acknowledge(self, item: FrozenRawFrame | FrozenRawGap) -> None:
        current = self._ordered.try_peek()
        if current is None:
            raise QmtPipelineError("QMT ingress acknowledgement has no ordered head")
        if current is not item:
            raise QmtPipelineError("QMT ingress acknowledgement is not the ordered head")
        consumed = self._ordered.try_consume()
        if consumed is not item:
            raise QmtPipelineError("QMT ingress consumer head changed unexpectedly")
        if isinstance(item, FrozenRawGap):
            self._consumed_gaps += 1
        else:
            self._consumed_by_lane[item.lane] += 1

    def snapshot(self) -> QmtIngressSnapshot:
        return QmtIngressSnapshot(
            frame_depth_by_lane={
                lane: self._published_by_lane[lane] - self._consumed_by_lane[lane]
                for lane in LEGACY_LANE_TO_FEED
            },
            gap_depth=self._published_gaps - self._consumed_gaps,
            ordered_depth=self._ordered.snapshot().depth,
            full_rejection_total=self._full_rejection_total,
        )

    def wait_for_item(self, *, timeout_seconds: float) -> bool:
        if timeout_seconds <= 0:
            raise QmtPipelineError("QMT ingress wait timeout must be positive")
        deadline = monotonic() + timeout_seconds
        while monotonic() < deadline:
            if self._ordered.try_peek() is not None:
                return True
            sleep(0)
        return self._ordered.try_peek() is not None

    def wake_waiters(self) -> None:
        # The consumer wait is a bounded yield loop; no producer-side wake lock
        # exists and runner shutdown observes the configured timeout.
        return None


@dataclass(frozen=True)
class QmtWorkerSnapshot:
    processed_frame_total: int
    processed_gap_total: int
    processing_failure_total: int
    last_success_utc_ns: int | None
    last_error_type: str | None


class QmtPipelineWorker:
    """Drain ordered frozen facts outside the SDK callback and persist before derive."""

    def __init__(
        self,
        *,
        ingress: OrderedQmtIngress,
        service: RealtimeService,
        derived_offset_store: JsonDerivedOffsetStore | AsyncDerivedOffsetStore,
    ) -> None:
        self._ingress = ingress
        self._service = service
        self._derived_offset_store = derived_offset_store
        self._pump_lock = Lock()
        self._snapshot_lock = Lock()
        self._processed_frame_total = 0
        self._processed_gap_total = 0
        self._processing_failure_total = 0
        self._last_success_utc_ns: int | None = None
        self._last_error_type: str | None = None

    def pump(self, *, max_events: int) -> int:
        if max_events <= 0:
            raise QmtPipelineError("QMT worker max_events must be positive")
        with self._pump_lock:
            handled = 0
            while handled < max_events:
                item = self._ingress.peek()
                if item is None:
                    break
                try:
                    if isinstance(item, FrozenRawGap):
                        stored = self._service.publish_gap(qmt_frozen_gap_to_raw(item))
                        self._derived_offset_store.advance(stored)
                    else:
                        raw, normalization_gap = qmt_frozen_frame_to_raw(item)
                        stored = self._service.publish_raw(raw)
                        self._derived_offset_store.advance(stored)
                        if normalization_gap is not None:
                            gap_stored = self._service.publish_gap(normalization_gap)
                            self._derived_offset_store.advance(gap_stored)
                except Exception as error:
                    with self._snapshot_lock:
                        self._processing_failure_total += 1
                        self._last_error_type = type(error).__name__
                    raise
                self._ingress.acknowledge(item)
                with self._snapshot_lock:
                    if isinstance(item, FrozenRawGap):
                        self._processed_gap_total += 1
                    else:
                        self._processed_frame_total += 1
                    self._last_success_utc_ns = time_ns()
                    self._last_error_type = None
                handled += 1
            return handled

    def drain(self) -> int:
        handled = 0
        while self._ingress.peek() is not None:
            handled += self.pump(max_events=1_024)
        return handled

    def snapshot(self) -> QmtWorkerSnapshot:
        with self._snapshot_lock:
            return QmtWorkerSnapshot(
                processed_frame_total=self._processed_frame_total,
                processed_gap_total=self._processed_gap_total,
                processing_failure_total=self._processing_failure_total,
                last_success_utc_ns=self._last_success_utc_ns,
                last_error_type=self._last_error_type,
            )


class QmtRunnerState(StrEnum):
    STOPPED = "stopped"
    RUNNING = "running"
    FAILED = "failed"


@dataclass(frozen=True)
class QmtRunnerSnapshot:
    state: QmtRunnerState
    thread_alive: bool
    failure_type: str | None


class QmtPipelineRunner:
    """Own one background worker loop without owning or importing a market SDK."""

    def __init__(
        self,
        *,
        ingress: OrderedQmtIngress,
        worker: QmtPipelineWorker,
        wait_timeout_seconds: float = 0.5,
    ) -> None:
        if wait_timeout_seconds <= 0:
            raise QmtPipelineError("QMT runner wait timeout must be positive")
        self._ingress = ingress
        self._worker = worker
        self._wait_timeout_seconds = wait_timeout_seconds
        self._stop = Event()
        self._thread: Thread | None = None
        self._state = QmtRunnerState.STOPPED
        self._failure_type: str | None = None
        self._lock = Lock()

    def start(self) -> None:
        with self._lock:
            if self._state is not QmtRunnerState.STOPPED or self._thread is not None:
                raise QmtPipelineError("QMT runner is already started")
            self._stop.clear()
            self._failure_type = None
            self._state = QmtRunnerState.RUNNING
            self._thread = Thread(
                target=self._run,
                name="qmt-pipeline-worker",
                daemon=False,
            )
            self._thread.start()

    def stop(self, *, drain: bool = True, timeout_seconds: float = 5.0) -> None:
        if timeout_seconds <= 0:
            raise QmtPipelineError("QMT runner stop timeout must be positive")
        with self._lock:
            thread = self._thread
            if thread is None:
                raise QmtPipelineError("QMT runner is not started")
            self._stop.set()
            self._ingress.wake_waiters()
        thread.join(timeout_seconds)
        if thread.is_alive():
            raise QmtPipelineError("QMT runner did not stop within its timeout")
        if drain:
            self._worker.drain()
        with self._lock:
            self._thread = None
            if self._state is not QmtRunnerState.FAILED:
                self._state = QmtRunnerState.STOPPED

    def snapshot(self) -> QmtRunnerSnapshot:
        with self._lock:
            return QmtRunnerSnapshot(
                state=self._state,
                thread_alive=self._thread is not None and self._thread.is_alive(),
                failure_type=self._failure_type,
            )

    def _run(self) -> None:
        try:
            while not self._stop.is_set():
                if not self._ingress.wait_for_item(
                    timeout_seconds=self._wait_timeout_seconds
                ):
                    continue
                self._worker.pump(max_events=1_024)
        except Exception as error:
            with self._lock:
                self._state = QmtRunnerState.FAILED
                self._failure_type = type(error).__name__


def qmt_frozen_frame_to_raw(
    frame: FrozenRawFrame,
) -> tuple[RawInput, RawGap | None]:
    document = frame.document
    metadata = document.get("source_metadata")
    if not isinstance(metadata, Mapping):
        raise QmtPipelineError("QMT frozen frame lacks source metadata")
    if metadata.get("source_id") != "qmt":
        raise QmtPipelineError("QMT frozen frame belongs to another source")
    expected_sha = metadata.get("payload_hash_sha256")
    if not isinstance(expected_sha, str) or sha256(frame.raw_payload).hexdigest() != expected_sha:
        raise QmtPipelineError("QMT frozen frame SHA-256 does not match")
    try:
        feed_kind = LEGACY_LANE_TO_FEED[frame.lane]
        source_session_id = _metadata_text(metadata, "source_session_id")
        source_sequence = _metadata_positive_int(metadata, "source_sequence")
        feed_sequence = _metadata_positive_int(metadata, "feed_sequence")
        received_at_utc_ns = _metadata_non_negative_int(
            metadata, "source_received_at_utc_ns"
        )
        sdk_release = _metadata_text(metadata, "qmt_sdk_version")
        field_revision = _metadata_text(metadata, "field_definition_version")
    except KeyError as error:
        raise QmtPipelineError("QMT frozen frame lane is unsupported") from error

    l2_update = None
    l2_book_event = None
    trade = None
    normalization_gap = None
    metadata_copy = {
        str(key): value
        for key, value in metadata.items()
        if value is None or isinstance(value, (str, int, float, bool))
    }
    if metadata.get("normalization_status") != "failed":
        try:
            normalized = normalize_qmt_callback(
                raw_payload=frame.raw_payload,
                payload_encoding=str(document["payload_encoding"]),
                feed_kind=feed_kind,
            )
            l2_update = normalized.l2_update
            l2_book_event = normalized.l2_book_event
            trade = normalized.trade
        except QmtNormalizationError as error:
            metadata_copy["normalization_status"] = "failed"
            metadata_copy["normalization_error_code"] = error.code
            normalization_gap = RawGap(
                source_id="qmt",
                source_session_id=source_session_id,
                source_generation=frame.generation,
                feed_kind=feed_kind,
                symbol=str(document["symbol"]),
                source_sequence_start=source_sequence,
                source_sequence_end=source_sequence,
                sequence_start=feed_sequence,
                sequence_end=feed_sequence,
                reason="callback_decode_failure",
                detected_at_utc_ns=received_at_utc_ns,
            )
    raw = RawInput(
        source_id="qmt",
        source_session_id=source_session_id,
        source_generation=frame.generation,
        source_sequence=source_sequence,
        feed_sequence=feed_sequence,
        feed_kind=feed_kind,
        symbol=str(document["symbol"]),
        exchange=str(document["exchange"]),
        received_at_utc_ns=received_at_utc_ns,
        payload_encoding=str(document["payload_encoding"]),
        raw_payload=frame.raw_payload,
        source_sdk_release=sdk_release,
        source_field_schema_revision=field_revision,
        l2_update=l2_update,
        l2_book_event=l2_book_event,
        trade=trade,
        metadata=metadata_copy,
    )
    return raw, normalization_gap


def qmt_frozen_gap_to_raw(gap: FrozenRawGap) -> RawGap:
    document = gap.document
    try:
        if document.get("source_id") != "qmt":
            raise QmtPipelineError("QMT frozen GAP belongs to another source")
        source_session_id = document.get("source_session_id")
        if not isinstance(source_session_id, str) or not source_session_id:
            raise QmtPipelineError("QMT frozen GAP lacks source session evidence")
        symbol = document.get("symbol")
        if symbol is not None and (not isinstance(symbol, str) or not symbol):
            raise QmtPipelineError("QMT frozen GAP symbol is invalid")
        return RawGap(
            source_id="qmt",
            source_session_id=source_session_id,
            source_generation=int(document["generation"]),
            feed_kind=LEGACY_LANE_TO_FEED[str(document["lane"])],
            symbol=symbol,
            source_sequence_start=int(document["callback_seq_start"]),
            source_sequence_end=int(document["callback_seq_end"]),
            sequence_start=int(document["lane_seq_start"]),
            sequence_end=int(document["lane_seq_end"]),
            reason=str(document["reason"]),
            detected_at_utc_ns=int(document["detected_at_utc_ns"]),
        )
    except (KeyError, TypeError, ValueError) as error:
        raise QmtPipelineError("QMT frozen GAP evidence is invalid") from error


@dataclass(frozen=True)
class QmtRuntimePaths:
    raw_wal: Path
    l2_checkpoints: Path
    bar_checkpoints: Path
    derived_offset: Path


@dataclass(frozen=True)
class QmtReplayRuntime:
    service: RealtimeService
    ingress: OrderedQmtIngress
    worker: QmtPipelineWorker
    adapter: QmtCallbackAdapter
    runner: QmtPipelineRunner
    derived_offset_store: JsonDerivedOffsetStore
    wal_replay_fact_total: int
    test_source_registry: WsTestSourceRegistry
    app: FastAPI


@dataclass(frozen=True)
class QmtProductionRuntime:
    service: RealtimeService
    ingress: OrderedQmtIngress
    worker: QmtPipelineWorker
    adapter: QmtCallbackAdapter
    runner: QmtPipelineRunner
    derived_offset_store: AsyncDerivedOffsetStore
    wal_replay_fact_total: int
    watermark_scheduler: BarWatermarkScheduler
    sdk_owner: QmtSdkOwner
    persistence: QmtAsyncPersistence
    app: FastAPI

    def start(
        self,
        *,
        activation: QmtOwnerActivation,
        subscription: SdkSubscription,
    ) -> SdkSessionDescriptor:
        """Start downstream processing before opening the single real SDK session."""
        self.runner.start()
        self.watermark_scheduler.start()
        try:
            return self.sdk_owner.start(
                activation=activation,
                subscription=subscription,
            )
        except Exception:
            self.watermark_scheduler.stop(final_tick=False)
            self.runner.stop(drain=False)
            self.persistence.close()
            raise

    def stop(self) -> None:
        """Stop SDK production first, then drain all accepted callback facts."""
        try:
            self.sdk_owner.stop()
        finally:
            try:
                self.watermark_scheduler.stop(final_tick=False)
            finally:
                self.runner.stop(drain=True)
            self.watermark_scheduler.tick()
            self.persistence.close()


@dataclass(frozen=True)
class QmtAsyncPersistence:
    raw: AsyncRawJournal
    l2: AsyncCheckpointStore
    bars: AsyncCheckpointStore
    derived: AsyncDerivedOffsetStore

    def close(self) -> None:
        """Drain persistence only after SDK and realtime workers have stopped."""
        errors: list[BaseException] = []
        for writer in (self.raw, self.l2, self.bars, self.derived):
            try:
                writer.close()
            except BaseException as error:
                errors.append(error)
        if errors:
            raise QmtPipelineError("QMT async persistence failed to stop") from errors[0]


def build_qmt_replay_runtime(
    *,
    catalog: SourceCatalog,
    paths: QmtRuntimePaths,
    source_session_id: str,
    source_generation: int,
    source_sdk_release: str,
    source_field_schema_revision: str,
    test_source_token: str,
    routing_metadata: Mapping[str, str | int | float | bool | None],
    trading_calendar: TradingSessionCalendar | None = None,
    worker_mode: Literal["synchronous", "background"] = "synchronous",
    lane_capacity: int = 1_024,
    wal_records_per_segment: int = 50_000,
    wal_max_segments_per_partition: int = 128,
) -> QmtReplayRuntime:
    if worker_mode not in {"synchronous", "background"}:
        raise QmtPipelineError("QMT replay worker_mode is unsupported")
    (
        service,
        ingress,
        worker,
        adapter,
        derived_offset_store,
        wal_replay_fact_total,
        persistence,
    ) = _build_qmt_data_plane(
        catalog=catalog,
        paths=paths,
        lane_capacity=lane_capacity,
        trading_calendar=trading_calendar,
        wal_records_per_segment=wal_records_per_segment,
        wal_max_segments_per_partition=wal_max_segments_per_partition,
        async_persistence=False,
    )
    adapter.activate_session(
        source_session_id=source_session_id,
        source_generation=source_generation,
        source_sdk_release=source_sdk_release,
        source_field_schema_revision=source_field_schema_revision,
        activation_reason="sdk_connect",
    )
    runner = QmtPipelineRunner(ingress=ingress, worker=worker)
    registry = WsTestSourceRegistry(
        adapters={"qmt": adapter},
        authorization_token=test_source_token,
        metadata_defaults_by_source={"qmt": routing_metadata},
        after_accept=(
            (lambda source_id: worker.drain())
            if worker_mode == "synchronous"
            else None
        ),
    )
    app = create_app(
        service,
        test_source_registry=registry,
        runtime_mode=RuntimeMode.REPLAY,
    )
    return QmtReplayRuntime(
        service,
        ingress,
        worker,
        adapter,
        runner,
        derived_offset_store,
        wal_replay_fact_total,
        registry,
        app,
    )


def build_qmt_production_runtime(
    *,
    catalog: SourceCatalog,
    paths: QmtRuntimePaths,
    sdk_client: SourceSdkClient,
    security_policy: PublicWsSecurityPolicy,
    trading_calendar: TradingSessionCalendar,
    owner_guard_passed: bool,
    lane_capacity: int = 8_192,
    wal_records_per_segment: int = 50_000,
    wal_max_segments_per_partition: int = 128,
) -> QmtProductionRuntime:
    if not owner_guard_passed:
        raise QmtPipelineError("QMT production runtime requires a passing owner guard")
    capability = catalog.capability("qmt")
    if not capability.enabled:
        raise QmtPipelineError("QMT production runtime requires enabled qmt capability")
    if not trading_calendar.approved_for_production:
        raise QmtPipelineError(
            "QMT production runtime requires a pinned approved trading calendar"
        )
    (
        service,
        ingress,
        worker,
        adapter,
        derived_offset_store,
        wal_replay_fact_total,
        persistence,
    ) = _build_qmt_data_plane(
        catalog=catalog,
        paths=paths,
        lane_capacity=lane_capacity,
        trading_calendar=trading_calendar,
        wal_records_per_segment=wal_records_per_segment,
        wal_max_segments_per_partition=wal_max_segments_per_partition,
        async_persistence=True,
    )
    if persistence is None or not isinstance(derived_offset_store, AsyncDerivedOffsetStore):
        raise QmtPipelineError("QMT production runtime lacks async persistence")
    owner = QmtSdkOwner(client=sdk_client, adapter=adapter)
    runner = QmtPipelineRunner(ingress=ingress, worker=worker)
    watermark_scheduler = BarWatermarkScheduler(service=service)
    app = create_app(
        service,
        runtime_mode=RuntimeMode.PRODUCTION,
        owner_guard_passed=True,
        security_policy=security_policy,
    )
    return QmtProductionRuntime(
        service,
        ingress,
        worker,
        adapter,
        runner,
        derived_offset_store,
        wal_replay_fact_total,
        watermark_scheduler,
        owner,
        persistence,
        app,
    )


def _build_qmt_data_plane(
    *,
    catalog: SourceCatalog,
    paths: QmtRuntimePaths,
    lane_capacity: int,
    trading_calendar: TradingSessionCalendar | None,
    wal_records_per_segment: int,
    wal_max_segments_per_partition: int,
    async_persistence: bool,
) -> tuple[
    RealtimeService,
    OrderedQmtIngress,
    QmtPipelineWorker,
    QmtCallbackAdapter,
    JsonDerivedOffsetStore | AsyncDerivedOffsetStore,
    int,
    QmtAsyncPersistence | None,
]:
    if lane_capacity <= 0:
        raise QmtPipelineError("QMT lane capacity must be positive")
    durable_raw_journal = JsonlRawWal(
        paths.raw_wal,
        tail_capacity=lane_capacity,
        records_per_segment=wal_records_per_segment,
        max_segments_per_partition=wal_max_segments_per_partition,
    )
    l2_checkpoint_store = JsonL2CheckpointStore(paths.l2_checkpoints)
    bar_checkpoint_store = JsonBarCheckpointStore(paths.bar_checkpoints)
    persistence: QmtAsyncPersistence | None = None
    if async_persistence:
        raw_journal = AsyncRawJournal(
            durable_raw_journal,
            capacity=_power_of_two_capacity(lane_capacity),
            tail_capacity=lane_capacity,
        )
        l2_store: object = AsyncCheckpointStore(
            l2_checkpoint_store,
            capacity=_power_of_two_capacity(lane_capacity),
            name="realtime-qmt-l2-checkpoint-writer",
        )
        bar_store: object = AsyncCheckpointStore(
            bar_checkpoint_store,
            capacity=_power_of_two_capacity(lane_capacity),
            name="realtime-qmt-bar-checkpoint-writer",
        )
    else:
        raw_journal = durable_raw_journal
        l2_store = l2_checkpoint_store
        bar_store = bar_checkpoint_store
    service = RealtimeService(
        catalog=catalog,
        retention_capacity=lane_capacity,
        raw_journal=raw_journal,
        l2_checkpoint_store=l2_store,
        bar_checkpoint_store=bar_store,
        trading_calendar=trading_calendar,
    )
    durable_derived_offset_store = JsonDerivedOffsetStore(paths.derived_offset)
    durable_derived_offset_store.validate_against_journal(durable_raw_journal)
    wal_replay_fact_total = recover_qmt_derived_from_wal(
        service,
        derived_offset_store=durable_derived_offset_store,
    )
    if async_persistence:
        assert isinstance(raw_journal, AsyncRawJournal)
        assert isinstance(l2_store, AsyncCheckpointStore)
        assert isinstance(bar_store, AsyncCheckpointStore)
        if not l2_store.flush(timeout_seconds=5) or not bar_store.flush(
            timeout_seconds=5
        ):
            raw_journal.close()
            l2_store.close()
            bar_store.close()
            raise QmtPipelineError("QMT recovery checkpoints did not persist")
        derived_offset_store: JsonDerivedOffsetStore | AsyncDerivedOffsetStore = (
            AsyncDerivedOffsetStore(
                durable_derived_offset_store,
                capacity=_power_of_two_capacity(lane_capacity),
                durable_sequence_provider=lambda: raw_journal.snapshot().durable_sequence,
            )
        )
        persistence = QmtAsyncPersistence(
            raw_journal, l2_store, bar_store, derived_offset_store
        )
    else:
        derived_offset_store = durable_derived_offset_store
    ingress = OrderedQmtIngress(
        capacity_by_lane={lane: lane_capacity for lane in LEGACY_LANE_TO_FEED},
        gap_capacity=lane_capacity,
    )
    callback_port = FrozenRawCallbackPort(
        ingress=FourLaneIngress({lane: ingress for lane in LEGACY_LANE_TO_FEED}),
        gap_publisher=ingress,
        timestamps=SystemTimestampPort(),
        max_records_per_callback=1_024,
        max_payload_bytes=1_048_576,
        sequence_assignment_mode=SequenceAssignmentMode.PRESERVE_INPUT,
    )
    bridge = QmtRawFactBridge(callback_port=callback_port, gap_publisher=ingress)
    adapter = QmtCallbackAdapter(bridge=bridge)
    worker = QmtPipelineWorker(
        ingress=ingress,
        service=service,
        derived_offset_store=derived_offset_store,
    )
    return (
        service,
        ingress,
        worker,
        adapter,
        derived_offset_store,
        wal_replay_fact_total,
        persistence,
    )


def _power_of_two_capacity(value: int) -> int:
    """Round a positive configured capacity up for fixed-mask live rings."""
    return 1 << (value - 1).bit_length()


def recover_qmt_derived_from_wal(
    service: RealtimeService,
    *,
    derived_offset_store: JsonDerivedOffsetStore,
) -> int:
    """Replay every verified QMT WAL fact; idempotent checkpoints skip completed work."""
    recovered = tuple(
        stored
        for stored in service.raw_journal.all_facts()
        if stored.journal_sequence > derived_offset_store.offset.journal_sequence
    )
    for stored in recovered:
        fact = qmt_stored_fact_to_raw(stored)
        if isinstance(fact, RawGap):
            receipt = service.publish_gap(fact)
        else:
            receipt = service.publish_raw(fact)
        derived_offset_store.advance(receipt)
    return len(recovered)


def qmt_stored_fact_to_raw(stored: StoredRawFact) -> RawInput | RawGap:
    """Reconstruct normalized QMT input from one checksum-verified raw WAL record."""
    if stored.source_id != "qmt":
        raise QmtPipelineError("QMT runtime WAL contains another source")
    payload = stored.payload
    try:
        feed_kind = FeedKind(str(payload["feed_kind"]))
        if stored.event_type == "raw.gap":
            symbol = payload.get("symbol")
            if symbol is not None and (not isinstance(symbol, str) or not symbol):
                raise QmtPipelineError("QMT WAL GAP symbol is invalid")
            return RawGap(
                source_id="qmt",
                source_session_id=_payload_text(payload, "source_session_id"),
                source_generation=_payload_positive_int(payload, "source_generation"),
                feed_kind=feed_kind,
                symbol=symbol,
                source_sequence_start=_payload_positive_int(
                    payload, "source_sequence_start"
                ),
                source_sequence_end=_payload_positive_int(
                    payload, "source_sequence_end"
                ),
                sequence_start=_payload_positive_int(payload, "sequence_start"),
                sequence_end=_payload_positive_int(payload, "sequence_end"),
                reason=_payload_text(payload, "reason"),
                detected_at_utc_ns=_payload_non_negative_int(
                    payload, "detected_at_utc_ns"
                ),
            )
        if stored.event_type != "raw.frame":
            raise QmtPipelineError("QMT WAL event type is unsupported")
        raw_payload_base64 = payload["raw_payload_base64"]
        if not isinstance(raw_payload_base64, str):
            raise QmtPipelineError("QMT WAL raw payload is not Base64 text")
        raw_payload = base64.b64decode(raw_payload_base64, validate=True)
        expected_sha = payload["payload_hash_sha256"]
        if not isinstance(expected_sha, str) or sha256(raw_payload).hexdigest() != expected_sha:
            raise QmtPipelineError("QMT WAL raw payload SHA-256 does not match")
        metadata_value = payload["metadata"]
        if not isinstance(metadata_value, Mapping) or any(
            not isinstance(key, str)
            or value is not None
            and not isinstance(value, (str, int, float, bool))
            for key, value in metadata_value.items()
        ):
            raise QmtPipelineError("QMT WAL metadata is invalid")
        metadata = dict(metadata_value)
        metadata["wal_verified"] = True
        metadata["wal_journal_sequence"] = stored.journal_sequence
        l2_update = None
        l2_book_event = None
        trade = None
        if metadata.get("normalization_status") != "failed":
            try:
                normalized = normalize_qmt_callback(
                    raw_payload=raw_payload,
                    payload_encoding=_payload_text(payload, "payload_encoding"),
                    feed_kind=feed_kind,
                )
            except QmtNormalizationError as error:
                # A verified raw fact must remain recoverable even when a newer
                # derived contract rejects its vendor fields.  Preserve the
                # bytes and identity, and let any adjacent raw.gap retain the
                # original loss evidence instead of trapping recovery forever.
                metadata["normalization_status"] = "failed"
                metadata["normalization_error_code"] = error.code
            else:
                l2_update = normalized.l2_update
                l2_book_event = normalized.l2_book_event
                trade = normalized.trade
        return RawInput(
            source_id="qmt",
            source_session_id=_payload_text(payload, "source_session_id"),
            source_generation=_payload_positive_int(payload, "source_generation"),
            source_sequence=_payload_positive_int(payload, "source_sequence"),
            feed_sequence=_payload_positive_int(payload, "feed_sequence"),
            feed_kind=feed_kind,
            symbol=_payload_text(payload, "symbol"),
            exchange=_payload_text(payload, "exchange"),
            received_at_utc_ns=_payload_non_negative_int(
                payload, "received_at_utc_ns"
            ),
            payload_encoding=_payload_text(payload, "payload_encoding"),
            raw_payload=raw_payload,
            source_sdk_release=_payload_text(payload, "source_sdk_release"),
            source_field_schema_revision=_payload_text(
                payload, "source_field_schema_revision"
            ),
            l2_update=l2_update,
            l2_book_event=l2_book_event,
            trade=trade,
            metadata=metadata,
        )
    except (KeyError, ValueError, TypeError, binascii.Error) as error:
        if isinstance(error, QmtPipelineError):
            raise
        raise QmtPipelineError("QMT WAL fact cannot be reconstructed") from error


def _metadata_text(metadata: Mapping[str, object], key: str) -> str:
    value = metadata.get(key)
    if not isinstance(value, str) or not value:
        raise QmtPipelineError(f"QMT frozen frame lacks {key}")
    return value


def _metadata_positive_int(metadata: Mapping[str, object], key: str) -> int:
    value = metadata.get(key)
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise QmtPipelineError(f"QMT frozen frame has invalid {key}")
    return value


def _metadata_non_negative_int(metadata: Mapping[str, object], key: str) -> int:
    value = metadata.get(key)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise QmtPipelineError(f"QMT frozen frame has invalid {key}")
    return value


def _payload_text(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise QmtPipelineError(f"QMT WAL fact lacks {key}")
    return value


def _payload_positive_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise QmtPipelineError(f"QMT WAL fact has invalid {key}")
    return value


def _payload_non_negative_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise QmtPipelineError(f"QMT WAL fact has invalid {key}")
    return value


__all__ = [
    "OrderedQmtIngress",
    "QmtIngressSnapshot",
    "QmtAsyncPersistence",
    "QmtPipelineError",
    "QmtPipelineWorker",
    "QmtPipelineRunner",
    "QmtProductionRuntime",
    "QmtReplayRuntime",
    "QmtRunnerSnapshot",
    "QmtRunnerState",
    "QmtRuntimePaths",
    "QmtWorkerSnapshot",
    "build_qmt_production_runtime",
    "build_qmt_replay_runtime",
    "recover_qmt_derived_from_wal",
    "qmt_frozen_frame_to_raw",
    "qmt_frozen_gap_to_raw",
    "qmt_stored_fact_to_raw",
]
