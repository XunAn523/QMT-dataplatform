from __future__ import annotations

import json

import pytest
import realtime.runtime.public_live_codec as codec

from realtime.runtime.ipc_stages import _public_envelope
from realtime.runtime.public_live_codec import (
    PublicLiveCodecError,
    decode_public_live_envelope,
    encode_public_live_envelope,
)
from realtime.streaming.contracts import StreamKind


def test_public_live_binary_round_trip_preserves_legacy_identity() -> None:
    payload = {
        "symbol": "600000.SH",
        "quality_state": "READY",
        "bids": [{"price": 10.1, "quantity": 100.0}],
        "asks": [{"price": 10.2, "quantity": 200.0}],
    }
    header, body = encode_public_live_envelope(
        source_id="qmt",
        stream=StreamKind.L2_BOOK.value,
        event_type="l2.book",
        payload=payload,
        published_at_utc_ns=123,
    )

    decoded = decode_public_live_envelope(header, body)
    assert decoded == _public_envelope(
        source_id="qmt",
        stream=StreamKind.L2_BOOK,
        event_type="l2.book",
        payload=payload,
        published_at_utc_ns=123,
    )


def test_decode_hashes_without_allocating_another_full_payload(monkeypatch):
    payload={"symbol":"600000.SH","unicode":"订单😀","data":[{"x":i} for i in range(100)]}
    header,body=encode_public_live_envelope(source_id="qmt",stream="l2-book",event_type="l2.book",
                                           payload=payload,published_at_utc_ns=123)
    expected=_public_envelope(source_id="qmt",stream=StreamKind.L2_BOOK,event_type="l2.book",
                              payload=payload,published_at_utc_ns=123)
    def forbidden(**kwargs): raise AssertionError("copying entire canonical payload for hashing")
    monkeypatch.setattr(codec,"_canonical_identity",forbidden)
    assert decode_public_live_envelope(header,body) == expected


def test_public_live_binary_rejects_unknown_truncated_and_invalid_payload() -> None:
    header, body = encode_public_live_envelope(
        source_id="qmt",
        stream=StreamKind.BARS.value,
        event_type="bar.update",
        payload={"symbol": "600000.SH"},
        published_at_utc_ns=123,
    )
    with pytest.raises(PublicLiveCodecError, match="version"):
        decode_public_live_envelope(b"BAD!" + header[4:], body)
    with pytest.raises(PublicLiveCodecError, match="length|bounds"):
        decode_public_live_envelope(header[:-1], body)
    with pytest.raises(PublicLiveCodecError, match="cannot be decoded"):
        decode_public_live_envelope(header, b"{")
    with pytest.raises(PublicLiveCodecError, match="finite JSON"):
        encode_public_live_envelope(
            source_id="qmt",
            stream=StreamKind.L2_BOOK.value,
            event_type="l2.book",
            payload={"price": float("nan")},
            published_at_utc_ns=123,
        )


def test_public_live_payload_is_canonical_and_bounded() -> None:
    header, body = encode_public_live_envelope(
        source_id="qmt",
        stream=StreamKind.L2_BOOK.value,
        event_type="l2.book",
        payload={"z": 1, "a": 2},
        published_at_utc_ns=0,
    )
    assert json.loads(body) == {"a": 2, "z": 1}
    assert body == b'{"a":2,"z":1}'
    assert decode_public_live_envelope(header, body)["event_type"] == "l2.book"
