from __future__ import annotations

from dataclasses import replace

import pytest

from realtime.fast_ingress.python.callback_freezer import (
    LANES,
    FreezeTimestamp,
    FourLaneIngress,
    FrozenRawCallbackPort,
    PublishDisposition,
    SequenceAssignmentMode,
)
from realtime.providers import ProviderCallback, QmtCallbackAdapter
from realtime.providers.qmt import QmtRawFactBridge, QmtRawFactBridgeError
from realtime.streaming import FeedKind, RawInput
from scripts.verify.verify_raw_contract import validate_document


class FixedTimestamps:
    def capture(self) -> FreezeTimestamp:
        return FreezeTimestamp(mono_ns=200, utc_ns=300)


class RecordingLane:
    def __init__(self) -> None:
        self.frames = []

    def try_publish(self, frame):
        self.frames.append(frame)
        return PublishDisposition.PUBLISHED


class RecordingGaps:
    def __init__(self) -> None:
        self.gaps = []

    def try_publish_gap(self, gap):
        self.gaps.append(gap)
        return PublishDisposition.PUBLISHED


def raw_input(*, source_sequence: int = 7, feed_sequence: int = 1) -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id="qmt-session-a",
        source_generation=4,
        source_sequence=source_sequence,
        feed_sequence=feed_sequence,
        feed_kind=FeedKind.L2_QUOTE,
        symbol="688525.SH",
        exchange="SH",
        received_at_utc_ns=100,
        payload_encoding="qmt-json-lossless",
        raw_payload=b'{"lastPrice":10.25}',
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-v1",
        metadata={
            "source_callback_type": "subscribe_quote",
            "trade_date": "2026-09-11",
            "market_key": "SH",
            "subscription_id": "qmt-l2quote",
            "subscription_config_hash": "a" * 64,
            "received_at_mono_ns": 90,
        },
    )


def build_bridge():
    lanes = {lane: RecordingLane() for lane in LANES}
    gaps = RecordingGaps()
    port = FrozenRawCallbackPort(
        ingress=FourLaneIngress(lanes),
        gap_publisher=gaps,
        timestamps=FixedTimestamps(),
        max_records_per_callback=8,
        max_payload_bytes=1_024,
        sequence_assignment_mode=SequenceAssignmentMode.PRESERVE_INPUT,
    )
    return QmtRawFactBridge(callback_port=port, gap_publisher=gaps), lanes, gaps


def callback(*, source_sequence: int, feed_sequence: int) -> ProviderCallback:
    raw = raw_input(source_sequence=source_sequence, feed_sequence=feed_sequence)
    return ProviderCallback(
        source_session_id=raw.source_session_id,
        source_sequence=raw.source_sequence,
        feed_sequence=raw.feed_sequence,
        feed_kind=raw.feed_kind,
        symbol=raw.symbol,
        exchange=raw.exchange,
        received_at_utc_ns=raw.received_at_utc_ns,
        payload_encoding=raw.payload_encoding,
        raw_payload=raw.raw_payload,
        source_callback_type="subscribe_quote",
        metadata=raw.metadata,
    )


def test_qmt_raw_bridge_preserves_canonical_identity_payload_and_sequences() -> None:
    bridge, lanes, _ = build_bridge()
    source = raw_input()

    bridge.emit_raw(source)

    [frame] = lanes["l2quote"].frames
    assert frame.raw_payload == source.raw_payload
    assert frame.callback_seq == source.source_sequence
    assert frame.lane_seq == source.feed_sequence
    assert frame.document["source_metadata"]["source_id"] == "qmt"
    assert frame.document["source_metadata"]["source_session_id"] == "qmt-session-a"
    assert frame.document["source_metadata"]["payload_hash_sha256"] == source.raw_message()[
        "payload_hash_sha256"
    ]
    assert validate_document("raw_frame", frame.to_contract_document()) == []


def test_qmt_adapter_gap_keeps_session_and_both_sequence_domains() -> None:
    bridge, lanes, gaps = build_bridge()
    adapter = QmtCallbackAdapter(bridge=bridge)
    adapter.activate_session(
        source_session_id="qmt-session-a",
        source_generation=4,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-v1",
        activation_reason="sdk_connect",
    )

    adapter.emit_callback(callback(source_sequence=1, feed_sequence=1))
    adapter.emit_callback(callback(source_sequence=2, feed_sequence=3))

    assert [frame.lane_seq for frame in lanes["l2quote"].frames] == [1, 3]
    [gap] = gaps.gaps
    document = gap.to_contract_document()
    assert document["source_id"] == "qmt"
    assert document["source_session_id"] == "qmt-session-a"
    assert document["callback_seq_start"] == document["callback_seq_end"] == 2
    assert (document["lane_seq_start"], document["lane_seq_end"]) == (2, 2)
    assert document["reason"] == "provider_feed_sequence_gap"
    assert validate_document("raw_gap", document) == []


def test_qmt_raw_bridge_prevalidates_an_event_batch_before_publishing() -> None:
    bridge, lanes, _ = build_bridge()
    invalid = replace(raw_input(source_sequence=8, feed_sequence=2), metadata={})

    with pytest.raises(QmtRawFactBridgeError, match="trade_date"):
        bridge.emit_events((raw_input(), invalid))

    assert sum(len(lane.frames) for lane in lanes.values()) == 0


def test_qmt_raw_bridge_requires_sequence_preservation() -> None:
    lanes = {lane: RecordingLane() for lane in LANES}
    gaps = RecordingGaps()
    port = FrozenRawCallbackPort(
        ingress=FourLaneIngress(lanes),
        gap_publisher=gaps,
        timestamps=FixedTimestamps(),
        max_records_per_callback=8,
        max_payload_bytes=1_024,
    )
    with pytest.raises(QmtRawFactBridgeError, match="preserve-input"):
        QmtRawFactBridge(callback_port=port, gap_publisher=gaps)
