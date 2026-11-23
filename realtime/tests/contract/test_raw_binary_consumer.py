from __future__ import annotations

import hashlib
import base64
import json

import pytest

from realtime.consumer.raw_binary import (
    RawBinaryFrameError,
    decode_raw_binary_frame,
    encode_raw_binary_frame,
)


def envelope(raw_payload: bytes = b"original-provider-bytes") -> dict[str, object]:
    return {
        "event_type": "raw.frame",
        "event_id": "raw-event",
        "subscription_id": "sub-1",
        "source_id": "qmt",
        "stream": "raw",
        "published_at_utc_ns": 1,
        "payload": {
            "source_session_id": "session",
            "source_generation": 1,
            "source_sequence": 1,
            "feed_sequence": 1,
            "feed_kind": "l2_quote",
            "symbol": "600000.SH",
            "exchange": "SH",
            "received_at_utc_ns": 1,
            "payload_encoding": "qmt-json-lossless",
            "payload_hash_sha256": hashlib.sha256(raw_payload).hexdigest(),
            "source_sdk_release": "fixture",
            "source_field_schema_revision": "fixture",
            "metadata": {},
        },
        "_raw_payload_bytes": raw_payload,
    }


def test_binary_raw_round_trip_preserves_exact_provider_bytes_without_base64() -> None:
    expected = b"\x00\xffprovider\x00payload"
    encoded = encode_raw_binary_frame(envelope(expected))
    assert expected in encoded
    assert b"raw_payload_base64" not in encoded

    decoded = decode_raw_binary_frame(encoded)
    assert decoded.raw_payload == expected
    assert decoded.envelope["event_type"] == "raw.frame"
    assert decoded.envelope["payload"]["symbol"] == "600000.SH"


def test_binary_raw_decoder_rejects_corruption_and_fixed_bound_overflow() -> None:
    encoded = encode_raw_binary_frame(envelope())
    with pytest.raises(RawBinaryFrameError, match="hash"):
        decode_raw_binary_frame(encoded[:-1] + bytes([encoded[-1] ^ 1]))
    with pytest.raises(RawBinaryFrameError, match="fixed bound"):
        encode_raw_binary_frame(envelope(b"1234"), max_payload_bytes=3)


def test_binary_raw_frame_avoids_base64_wire_expansion() -> None:
    raw_payload = b"x" * 65_536
    binary = encode_raw_binary_frame(envelope(raw_payload))
    json_envelope = envelope(raw_payload)
    json_envelope.pop("_raw_payload_bytes")
    json_envelope["payload"]["raw_payload_base64"] = base64.b64encode(
        raw_payload
    ).decode("ascii")
    encoded_json = json.dumps(json_envelope, separators=(",", ":")).encode("utf-8")
    assert len(binary) < len(encoded_json) * 0.8
