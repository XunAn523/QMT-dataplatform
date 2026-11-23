"""Lossless bridge from canonical QMT raw events to the four-lane fact ingress."""

from __future__ import annotations

import base64
import re
from dataclasses import dataclass
from hashlib import sha256
from types import MappingProxyType
from typing import Mapping

from blake3 import blake3

from realtime.fast_ingress.python.callback_freezer import (
    GapPublisher,
    FrozenRawCallbackPort,
    FrozenRawGap,
    PublishDisposition,
    SequenceAssignmentMode,
)
from realtime.poller_owner.replay_callback_adapter import (
    InboundCallbackBatch,
    InboundCallbackRecord,
)
from realtime.streaming.contracts import FeedKind, RawGap, RawInput


FEED_TO_LEGACY_LANE = {
    FeedKind.L1_TICK: "l1tick",
    FeedKind.L2_QUOTE: "l2quote",
    FeedKind.L2_ORDER: "l2order",
    FeedKind.L2_TRANSACTION: "l2transaction",
}
_SAFE_IDENTIFIER = re.compile(r"^[A-Za-z0-9._:-]+$")


class QmtRawFactBridgeError(ValueError):
    """A canonical QMT event cannot be represented by the retained raw-fact contract."""


def _metadata_text(metadata: Mapping[str, object], field_name: str) -> str:
    value = metadata.get(field_name)
    if not isinstance(value, str) or not value:
        raise QmtRawFactBridgeError(f"raw metadata requires non-empty {field_name}")
    return value


def _safe_identifier(value: str, field_name: str, *, maximum: int = 128) -> str:
    if len(value) > maximum or _SAFE_IDENTIFIER.fullmatch(value) is None:
        raise QmtRawFactBridgeError(f"{field_name} is not safe legacy raw identity text")
    return value


def qmt_raw_to_inbound_batch(raw: RawInput) -> InboundCallbackBatch:
    """Convert one canonical event without changing its payload or source evidence."""
    if raw.source_id != "qmt":
        raise QmtRawFactBridgeError("QMT raw-fact bridge accepts only source_id=qmt")
    metadata = dict(raw.metadata)
    trade_date = _metadata_text(metadata, "trade_date")
    market_key = _safe_identifier(_metadata_text(metadata, "market_key"), "market_key", maximum=64)
    subscription_id = _safe_identifier(
        _metadata_text(metadata, "subscription_id"), "subscription_id"
    )
    subscription_hash = _metadata_text(metadata, "subscription_config_hash").lower()
    if len(subscription_hash) != 64 or any(character not in "0123456789abcdef" for character in subscription_hash):
        raise QmtRawFactBridgeError("subscription_config_hash must be a SHA-256 hexadecimal digest")
    mono_ns = metadata.get("received_at_mono_ns", 0)
    if not isinstance(mono_ns, int) or isinstance(mono_ns, bool) or mono_ns < 0:
        raise QmtRawFactBridgeError("received_at_mono_ns must be a non-negative integer")

    lane = FEED_TO_LEGACY_LANE[raw.feed_kind]
    source_metadata = {
        **metadata,
        "callback_type": str(metadata.get("source_callback_type", "qmt_callback")),
        "qmt_sdk_version": raw.source_sdk_release,
        "field_definition_version": raw.source_field_schema_revision,
        "source_id": raw.source_id,
        "source_session_id": raw.source_session_id,
        "source_sequence": raw.source_sequence,
        "feed_sequence": raw.feed_sequence,
        "payload_hash_sha256": sha256(raw.raw_payload).hexdigest(),
        "source_received_at_utc_ns": raw.received_at_utc_ns,
    }
    document = {
        "contract_version": "raw_frame.v1",
        "lane": lane,
        "generation": raw.source_generation,
        "callback_seq": raw.source_sequence,
        "lane_seq": raw.feed_sequence,
        "record_index": 0,
        "callback_batch_size": 1,
        "received_at_mono_ns": mono_ns,
        "received_at_utc_ns": raw.received_at_utc_ns,
        "trade_date": trade_date,
        "market_key": market_key,
        "symbol": raw.symbol,
        "exchange": raw.exchange,
        "subscription_id": subscription_id,
        "subscription_config_hash": subscription_hash,
        "payload_encoding": raw.payload_encoding,
        "raw_payload_base64": base64.b64encode(raw.raw_payload).decode("ascii"),
        "payload_hash_blake3": blake3(raw.raw_payload).hexdigest(),
        "source_metadata": source_metadata,
    }
    record = InboundCallbackRecord(
        lane=lane,
        record_index=0,
        raw_frame=MappingProxyType(document),
    )
    return InboundCallbackBatch(
        callback_seq=raw.source_sequence,
        generation=raw.source_generation,
        trade_date=trade_date,
        subscription_config_hash=subscription_hash,
        recorded_at_mono_ns=mono_ns,
        records=(record,),
    )


def qmt_gap_to_frozen(gap: RawGap) -> FrozenRawGap:
    """Preserve canonical session/feed loss evidence in the retained GAP contract."""
    if gap.source_id != "qmt":
        raise QmtRawFactBridgeError("QMT raw-fact bridge accepts only source_id=qmt")
    source_session_id = _safe_identifier(gap.source_session_id, "source_session_id")
    lane = FEED_TO_LEGACY_LANE[gap.feed_kind]
    incident_session = sha256(source_session_id.encode("utf-8")).hexdigest()[:12]
    document = {
        "contract_version": "raw_gap.v1",
        "source_id": gap.source_id,
        "source_session_id": source_session_id,
        "symbol": gap.symbol,
        "generation": gap.source_generation,
        "lane": lane,
        "callback_seq_start": gap.source_sequence_start,
        "callback_seq_end": gap.source_sequence_end,
        "lane_seq_start": gap.sequence_start,
        "lane_seq_end": gap.sequence_end,
        "reason": gap.reason,
        "detection_location": "callback",
        "detected_at_utc_ns": gap.detected_at_utc_ns,
        "lost_record_upper_bound": gap.sequence_end - gap.sequence_start + 1,
        "recoverable": True,
        "incident_id": (
            f"provider-gap.{gap.source_id}.{incident_session}.g{gap.source_generation}."
            f"{lane}.s{gap.sequence_start}-{gap.sequence_end}"
        ),
    }
    return FrozenRawGap(document=MappingProxyType(document))


@dataclass(frozen=True)
class QmtRawFactBridge:
    """Source adapter that sends QMT facts to one bounded four-lane callback port."""

    callback_port: FrozenRawCallbackPort
    gap_publisher: GapPublisher
    source_id: str = "qmt"

    def __post_init__(self) -> None:
        if self.source_id != "qmt":
            raise QmtRawFactBridgeError("QMT raw-fact bridge identity is fixed to qmt")
        if self.callback_port.sequence_assignment_mode is not SequenceAssignmentMode.PRESERVE_INPUT:
            raise QmtRawFactBridgeError(
                "QMT raw-fact bridge requires a preserve-input callback port"
            )

    def emit_raw(self, raw: RawInput) -> None:
        self.emit_events((raw,))

    def emit_gap(self, gap: RawGap) -> None:
        self.emit_events((gap,))

    def emit_events(self, events: tuple[RawInput | RawGap, ...]) -> None:
        if not events:
            raise QmtRawFactBridgeError("raw-fact event batch must be non-empty")
        converted: list[InboundCallbackBatch | FrozenRawGap] = []
        for event in events:
            if event.source_id != self.source_id:
                raise QmtRawFactBridgeError("raw-fact event belongs to another source")
            converted.append(
                qmt_gap_to_frozen(event)
                if isinstance(event, RawGap)
                else qmt_raw_to_inbound_batch(event)
            )
        for item in converted:
            if isinstance(item, FrozenRawGap):
                disposition = self.gap_publisher.try_publish_gap(item)
                if disposition is not PublishDisposition.PUBLISHED:
                    raise QmtRawFactBridgeError("raw-fact GAP sink is full")
                self.callback_port.accept_external_gap(item)
            else:
                self.callback_port.accept_inbound_batch(item)


__all__ = [
    "FEED_TO_LEGACY_LANE",
    "QmtRawFactBridge",
    "QmtRawFactBridgeError",
    "qmt_gap_to_frozen",
    "qmt_raw_to_inbound_batch",
]
