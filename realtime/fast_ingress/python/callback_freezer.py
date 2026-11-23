"""Bounded, QMT-free callback freeze and one-shot four-lane ingress dispatch.

The owner supplies complete ``InboundCallbackBatch`` objects through the single
``RawCallbackPort``.  This module freezes each bounded record into an immutable
raw-frame view, claims its recorded sequence evidence, and performs exactly one
nonblocking publish attempt for that record.  It owns no worker, fd, timer,
network connection, disk path, or retry loop.
"""

from __future__ import annotations

import base64
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Protocol

from blake3 import blake3

from realtime.poller_owner.replay_callback_adapter import InboundCallbackBatch


LANES = ("l1tick", "l2quote", "l2order", "l2transaction")


class CallbackFreezeError(ValueError):
    """Raised before publishing when callback evidence cannot be frozen safely."""


class PublishDisposition(StrEnum):
    """The only nonblocking outcomes accepted from an ingress publisher."""

    PUBLISHED = "PUBLISHED"
    FULL = "FULL"


class SequenceAssignmentMode(StrEnum):
    """Whether the port allocates new owner sequence values or replays sealed evidence."""

    OWNER_ALLOCATED = "owner_allocated"
    REPLAY_RECORDED = "replay_recorded"
    PRESERVE_INPUT = "preserve_input"


@dataclass(frozen=True)
class FreezeTimestamp:
    """The callback-boundary timestamp shared by every record in one callback batch."""

    mono_ns: int
    utc_ns: int

    def __post_init__(self) -> None:
        if self.mono_ns < 0 or self.utc_ns < 0:
            raise CallbackFreezeError("callback timestamps must not be negative")


class CallbackTimestampPort(Protocol):
    """Startup-bound timestamp source; the callback does not perform time setup."""

    def capture(self) -> FreezeTimestamp:
        """Capture the preconfigured monotonic-raw and UTC timestamp pair once."""


@dataclass(frozen=True)
class FrozenRawFrame:
    """An immutable contract frame and its lossless decoded payload bytes."""

    document: Mapping[str, Any]
    raw_payload: bytes

    @property
    def lane(self) -> str:
        return str(self.document["lane"])

    @property
    def generation(self) -> int:
        return int(self.document["generation"])

    @property
    def callback_seq(self) -> int:
        return int(self.document["callback_seq"])

    @property
    def lane_seq(self) -> int:
        return int(self.document["lane_seq"])

    def to_contract_document(self) -> dict[str, Any]:
        """Return a detached contract document for downstream codec or verifier use."""
        document = dict(self.document)
        document["source_metadata"] = dict(self.document["source_metadata"])
        return document


@dataclass(frozen=True)
class FrozenRawGap:
    """An immutable explicit ingress overflow fact."""

    document: Mapping[str, Any]

    def to_contract_document(self) -> dict[str, Any]:
        """Return a detached contract document for downstream codec or verifier use."""
        return dict(self.document)


class LanePublisher(Protocol):
    """The minimal native-ingress binding used by callback code."""

    def try_publish(self, frame: FrozenRawFrame) -> PublishDisposition:
        """Make exactly one immediate publish attempt for a pre-frozen frame."""


class GapPublisher(Protocol):
    """The bounded control-plane sink for explicit ingress-overflow facts."""

    def try_publish_gap(self, gap: FrozenRawGap) -> PublishDisposition:
        """Make exactly one immediate publish attempt for a pre-frozen gap."""


class FourLaneIngress:
    """Lane-isolated, one-shot publisher selection with no cross-lane fallback."""

    def __init__(self, publishers: Mapping[str, LanePublisher]) -> None:
        if set(publishers) != set(LANES):
            raise CallbackFreezeError("publishers must contain exactly one publisher for each raw lane")
        self._publishers = MappingProxyType(dict(publishers))

    def try_publish(self, frame: FrozenRawFrame) -> PublishDisposition:
        """Route a frame to only its own lane and return the immediate result."""
        return self._publishers[frame.lane].try_publish(frame)


@dataclass(frozen=True)
class CallbackPublishResult:
    """Bounded callback outcome retained for health and offline assertions."""

    callback_seq: int
    frozen_frames: tuple[FrozenRawFrame, ...]
    emitted_gaps: tuple[FrozenRawGap, ...]
    published_frame_count: int
    ingress_full_count: int
    published_gap_count: int
    unreported_gap_count: int


class FrozenRawCallbackPort:
    """Freeze complete replay batches, then publish every record exactly once per lane."""

    def __init__(
        self,
        *,
        ingress: FourLaneIngress,
        gap_publisher: GapPublisher,
        timestamps: CallbackTimestampPort,
        max_records_per_callback: int,
        max_payload_bytes: int,
        sequence_assignment_mode: SequenceAssignmentMode = SequenceAssignmentMode.OWNER_ALLOCATED,
    ) -> None:
        if max_records_per_callback <= 0:
            raise CallbackFreezeError("max_records_per_callback must be positive")
        if max_payload_bytes <= 0:
            raise CallbackFreezeError("max_payload_bytes must be positive")
        self._ingress = ingress
        self._gap_publisher = gap_publisher
        self._timestamps = timestamps
        self._max_records_per_callback = max_records_per_callback
        self._max_payload_bytes = max_payload_bytes
        self._sequence_assignment_mode = sequence_assignment_mode
        self._last_recorded_callback_seq_by_generation: dict[int, int] = {}
        self._last_recorded_lane_seq_by_generation: dict[tuple[int, str], int] = {}
        self._last_assigned_callback_seq_by_generation: dict[int, int] = {}
        self._last_assigned_lane_seq_by_generation: dict[tuple[int, str], int] = {}
        self.last_result: CallbackPublishResult | None = None

    @property
    def sequence_assignment_mode(self) -> SequenceAssignmentMode:
        return self._sequence_assignment_mode

    def accept_inbound_batch(self, batch: InboundCallbackBatch) -> None:
        """Capture once, freeze all bounded records, and perform one publish attempt each."""
        timestamp = self._timestamps.capture()
        frames = self._freeze_batch(batch, timestamp)
        frames = self._claim_and_assign_sequences(batch, frames)
        gaps: list[FrozenRawGap] = []
        published_frame_count = 0
        ingress_full_count = 0
        published_gap_count = 0
        unreported_gap_count = 0
        for frame in frames:
            disposition = self._ingress.try_publish(frame)
            if disposition is PublishDisposition.PUBLISHED:
                published_frame_count += 1
                continue
            if disposition is not PublishDisposition.FULL:
                raise CallbackFreezeError(f"unsupported ingress disposition: {disposition!r}")
            ingress_full_count += 1
            gap = self._ingress_full_gap(frame, timestamp.utc_ns)
            gaps.append(gap)
            gap_disposition = self._gap_publisher.try_publish_gap(gap)
            if gap_disposition is PublishDisposition.PUBLISHED:
                published_gap_count += 1
            elif gap_disposition is PublishDisposition.FULL:
                unreported_gap_count += 1
            else:
                raise CallbackFreezeError(f"unsupported gap disposition: {gap_disposition!r}")
        self.last_result = CallbackPublishResult(
            callback_seq=frames[0].callback_seq,
            frozen_frames=frames,
            emitted_gaps=tuple(gaps),
            published_frame_count=published_frame_count,
            ingress_full_count=ingress_full_count,
            published_gap_count=published_gap_count,
            unreported_gap_count=unreported_gap_count,
        )

    def accept_external_gap(self, gap: FrozenRawGap) -> None:
        """Advance one preserved-input lane only after its explicit GAP was published."""
        if self._sequence_assignment_mode is not SequenceAssignmentMode.PRESERVE_INPUT:
            raise CallbackFreezeError("external GAP evidence requires preserve-input mode")
        document = gap.document
        try:
            generation = int(document["generation"])
            lane = str(document["lane"])
            sequence_start = int(document["lane_seq_start"])
            sequence_end = int(document["lane_seq_end"])
        except (KeyError, TypeError, ValueError) as error:
            raise CallbackFreezeError("external GAP lacks lane sequence evidence") from error
        if generation <= 0 or lane not in LANES or sequence_start <= 0 or sequence_end < sequence_start:
            raise CallbackFreezeError("external GAP lane sequence evidence is invalid")
        key = (generation, lane)
        previous = self._last_recorded_lane_seq_by_generation.get(key)
        expected_start = 1 if previous is None else previous + 1
        if sequence_start != expected_start:
            raise CallbackFreezeError("external GAP must begin at the next lane sequence")
        self._last_recorded_lane_seq_by_generation[key] = sequence_end
        self._last_assigned_lane_seq_by_generation[key] = sequence_end

    def _freeze_batch(
        self,
        batch: InboundCallbackBatch,
        timestamp: FreezeTimestamp,
    ) -> tuple[FrozenRawFrame, ...]:
        record_count = len(batch.records)
        if batch.generation <= 0 or batch.callback_seq <= 0:
            raise CallbackFreezeError("batch generation and callback_seq must be positive")
        if record_count == 0 or record_count > self._max_records_per_callback:
            raise CallbackFreezeError("callback record count exceeds its configured fixed bound")
        frozen: list[FrozenRawFrame] = []
        for expected_index, record in enumerate(batch.records):
            source = record.raw_frame
            if record.lane != source.get("lane"):
                raise CallbackFreezeError("inbound record lane does not match its raw-frame evidence")
            frozen.append(
                self._freeze_record(
                    source=source,
                    batch=batch,
                    expected_index=expected_index,
                    record_count=record_count,
                    timestamp=timestamp,
                )
            )
        return tuple(frozen)

    def _freeze_record(
        self,
        *,
        source: Mapping[str, Any],
        batch: InboundCallbackBatch,
        expected_index: int,
        record_count: int,
        timestamp: FreezeTimestamp,
    ) -> FrozenRawFrame:
        required = {
            "contract_version",
            "lane",
            "generation",
            "callback_seq",
            "lane_seq",
            "record_index",
            "callback_batch_size",
            "trade_date",
            "market_key",
            "symbol",
            "exchange",
            "subscription_id",
            "subscription_config_hash",
            "payload_encoding",
            "raw_payload_base64",
            "payload_hash_blake3",
            "source_metadata",
        }
        if not required.issubset(source):
            raise CallbackFreezeError("inbound record lacks required raw-frame evidence")
        lane = source["lane"]
        if lane not in LANES:
            raise CallbackFreezeError(f"unknown raw lane: {lane!r}")
        if source["contract_version"] != "raw_frame.v1":
            raise CallbackFreezeError("inbound record contract_version must be raw_frame.v1")
        if source["generation"] != batch.generation or source["callback_seq"] != batch.callback_seq:
            raise CallbackFreezeError("inbound record does not match its callback generation/sequence")
        if (
            source["trade_date"] != batch.trade_date
            or source["subscription_config_hash"] != batch.subscription_config_hash
        ):
            raise CallbackFreezeError("inbound record does not match its callback routing evidence")
        if source["record_index"] != expected_index or source["callback_batch_size"] != record_count:
            raise CallbackFreezeError("inbound record does not preserve callback batch boundaries")
        if not isinstance(source["lane_seq"], int) or source["lane_seq"] <= 0:
            raise CallbackFreezeError("inbound record lane_seq must be positive")
        try:
            raw_payload = base64.b64decode(source["raw_payload_base64"], validate=True)
        except (TypeError, ValueError) as error:
            raise CallbackFreezeError("inbound record raw payload is not valid base64") from error
        if len(raw_payload) > self._max_payload_bytes:
            raise CallbackFreezeError("inbound record payload exceeds its configured fixed bound")
        if blake3(raw_payload).hexdigest() != source["payload_hash_blake3"]:
            raise CallbackFreezeError("inbound record payload hash does not match lossless payload bytes")
        metadata = source["source_metadata"]
        if not isinstance(metadata, Mapping):
            raise CallbackFreezeError("inbound record source_metadata must be a mapping")
        document = dict(source)
        document["record_index"] = expected_index
        document["callback_batch_size"] = record_count
        document["received_at_mono_ns"] = timestamp.mono_ns
        document["received_at_utc_ns"] = timestamp.utc_ns
        document["source_metadata"] = MappingProxyType(dict(metadata))
        return FrozenRawFrame(document=MappingProxyType(document), raw_payload=raw_payload)

    def _claim_and_assign_sequences(
        self,
        batch: InboundCallbackBatch,
        frames: tuple[FrozenRawFrame, ...],
    ) -> tuple[FrozenRawFrame, ...]:
        previous_callback = self._last_recorded_callback_seq_by_generation.get(batch.generation)
        if previous_callback is not None and batch.callback_seq <= previous_callback:
            raise CallbackFreezeError("callback_seq must strictly increase within one generation")
        expected_recorded_lane_sequences = dict(self._last_recorded_lane_seq_by_generation)
        for frame in frames:
            key = (frame.generation, frame.lane)
            previous_lane_seq = expected_recorded_lane_sequences.get(key)
            if previous_lane_seq is None:
                if frame.lane_seq != 1:
                    raise CallbackFreezeError("first lane_seq in a generation must be one or an explicit gap")
            elif frame.lane_seq != previous_lane_seq + 1:
                raise CallbackFreezeError("lane_seq must be contiguous or accompanied by an explicit gap")
            expected_recorded_lane_sequences[key] = frame.lane_seq
        assigned_callback_sequences = dict(self._last_assigned_callback_seq_by_generation)
        assigned_lane_sequences = dict(self._last_assigned_lane_seq_by_generation)
        if self._sequence_assignment_mode in {
            SequenceAssignmentMode.REPLAY_RECORDED,
            SequenceAssignmentMode.PRESERVE_INPUT,
        }:
            assigned_callback_seq = batch.callback_seq
        else:
            assigned_callback_seq = assigned_callback_sequences.get(batch.generation, 0) + 1
        assigned_callback_sequences[batch.generation] = assigned_callback_seq
        assigned_frames: list[FrozenRawFrame] = []
        for frame in frames:
            key = (frame.generation, frame.lane)
            if self._sequence_assignment_mode in {
                SequenceAssignmentMode.REPLAY_RECORDED,
                SequenceAssignmentMode.PRESERVE_INPUT,
            }:
                assigned_lane_seq = frame.lane_seq
            else:
                assigned_lane_seq = assigned_lane_sequences.get(key, 0) + 1
            assigned_lane_sequences[key] = assigned_lane_seq
            assigned_frames.append(
                self._with_assigned_sequences(
                    frame,
                    callback_seq=assigned_callback_seq,
                    lane_seq=assigned_lane_seq,
                )
            )
        self._last_recorded_callback_seq_by_generation[batch.generation] = batch.callback_seq
        self._last_recorded_lane_seq_by_generation = expected_recorded_lane_sequences
        self._last_assigned_callback_seq_by_generation = assigned_callback_sequences
        self._last_assigned_lane_seq_by_generation = assigned_lane_sequences
        return tuple(assigned_frames)

    @staticmethod
    def _with_assigned_sequences(
        frame: FrozenRawFrame,
        *,
        callback_seq: int,
        lane_seq: int,
    ) -> FrozenRawFrame:
        document = frame.to_contract_document()
        metadata = dict(document["source_metadata"])
        metadata["recorded_callback_seq"] = frame.callback_seq
        metadata["recorded_lane_seq"] = frame.lane_seq
        document["callback_seq"] = callback_seq
        document["lane_seq"] = lane_seq
        document["source_metadata"] = MappingProxyType(metadata)
        return FrozenRawFrame(document=MappingProxyType(document), raw_payload=frame.raw_payload)

    @staticmethod
    def _ingress_full_gap(frame: FrozenRawFrame, detected_at_utc_ns: int) -> FrozenRawGap:
        metadata = frame.document["source_metadata"]
        document = {
            "contract_version": "raw_gap.v1",
            "generation": frame.generation,
            "lane": frame.lane,
            "callback_seq_start": frame.callback_seq,
            "callback_seq_end": frame.callback_seq,
            "lane_seq_start": frame.lane_seq,
            "lane_seq_end": frame.lane_seq,
            "reason": "ingress_full",
            "detection_location": "callback",
            "detected_at_utc_ns": detected_at_utc_ns,
            "lost_record_upper_bound": 1,
            "recoverable": True,
            "incident_id": (
                f"ingress-full.g{frame.generation}.c{frame.callback_seq}."
                f"{frame.lane}.s{frame.lane_seq}"
            ),
        }
        source_id = metadata.get("source_id")
        source_session_id = metadata.get("source_session_id")
        if isinstance(source_id, str) and source_id:
            document["source_id"] = source_id
        if isinstance(source_session_id, str) and source_session_id:
            document["source_session_id"] = source_session_id
        symbol = frame.document.get("symbol")
        if isinstance(symbol, str) and symbol:
            document["symbol"] = symbol
        return FrozenRawGap(document=MappingProxyType(document))
