from __future__ import annotations

import pytest

from realtime.runtime.fact_codec import (
    FactCodecError,
    decode_live_fact,
    encode_live_fact,
)
from realtime.streaming import FeedKind, L2Update, RawGap, RawInput


def raw_fact() -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id="session-一",
        source_generation=7,
        source_sequence=11,
        feed_sequence=9,
        feed_kind=FeedKind.L2_QUOTE,
        symbol="600000.SH",
        exchange="SSE",
        received_at_utc_ns=123,
        payload_encoding="qmt-json-lossless",
        raw_payload=b"\x00\xfforiginal-bytes",
        source_sdk_release="sdk-fixture",
        source_field_schema_revision="fields-v1",
        metadata={
            "none": None,
            "text": "值",
            "integer": -7,
            "float": 1.25,
            "false": False,
            "true": True,
        },
    )


def test_live_raw_fact_round_trip_keeps_payload_outside_binary_header() -> None:
    fact = raw_fact()
    header, payload = encode_live_fact(fact)

    assert payload is fact.raw_payload
    assert fact.raw_payload not in header
    assert b"base64" not in header.lower()
    assert decode_live_fact(header, payload) == fact


def test_live_gap_round_trip_uses_empty_payload_frame() -> None:
    gap = RawGap(
        source_id="qmt",
        source_session_id="session-1",
        source_generation=7,
        feed_kind=FeedKind.L2_ORDER,
        symbol=None,
        source_sequence_start=11,
        source_sequence_end=12,
        sequence_start=8,
        sequence_end=9,
        reason="fixture_gap",
        detected_at_utc_ns=123,
    )

    header, payload = encode_live_fact(gap)

    assert payload == b""
    assert decode_live_fact(header, payload) == gap


def test_live_raw_codec_rejects_derived_objects_and_corruption() -> None:
    derived = RawInput(
        **{
            **raw_fact().__dict__,
            "raw_payload": b'{"operation":"snapshot"}',
            "l2_update": L2Update(operation="snapshot", event_time_ns=1),
        }
    )
    with pytest.raises(FactCodecError, match="cannot carry derived"):
        encode_live_fact(derived)

    header, payload = encode_live_fact(raw_fact())
    with pytest.raises(FactCodecError, match="checksum"):
        decode_live_fact(header, payload + b"changed")
    with pytest.raises(FactCodecError, match="truncated"):
        decode_live_fact(header[:-1], payload)


def test_live_raw_codec_rejects_unbounded_or_non_finite_metadata() -> None:
    oversized = RawInput(
        **{
            **raw_fact().__dict__,
            "metadata": {"oversized": "x" * 65_535},
        }
    )
    with pytest.raises(FactCodecError, match="fixed bound"):
        encode_live_fact(oversized)

    non_finite = RawInput(
        **{
            **raw_fact().__dict__,
            "metadata": {"value": float("nan")},
        }
    )
    with pytest.raises(FactCodecError, match="unsupported"):
        encode_live_fact(non_finite)
