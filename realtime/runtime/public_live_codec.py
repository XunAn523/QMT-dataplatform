"""Bounded binary envelope for derived events on the internal live bus."""

from __future__ import annotations

import hashlib
import json
from functools import lru_cache
from struct import Struct, error as StructError
from typing import Mapping


PUBLIC_LIVE_CODEC_VERSION = b"RPE1"
_HEADER = Struct(">4sHHHQ")
_MAX_TEXT_BYTES = 1_024
_MAX_PAYLOAD_BYTES = 1_048_576


class PublicLiveCodecError(ValueError):
    """A derived live envelope is malformed or outside fixed bounds."""


def encode_public_live_envelope(
    *,
    source_id: str,
    stream: str,
    event_type: str,
    payload: Mapping[str, object],
    published_at_utc_ns: int,
) -> tuple[bytes, bytes]:
    """Encode scalars in a fixed header and the business payload exactly once."""
    if (
        not isinstance(payload, Mapping)
        or any(not isinstance(key, str) for key in payload)
        or isinstance(published_at_utc_ns, bool)
        or not isinstance(published_at_utc_ns, int)
        or published_at_utc_ns < 0
    ):
        raise PublicLiveCodecError("public live envelope fields are invalid")
    source = _text_bytes(source_id)
    stream_bytes = _text_bytes(stream)
    event = _text_bytes(event_type)
    try:
        payload_bytes = json.dumps(
            payload if isinstance(payload, dict) else dict(payload),
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError) as error:
        raise PublicLiveCodecError("public live payload is not finite JSON") from error
    if len(payload_bytes) > _MAX_PAYLOAD_BYTES:
        raise PublicLiveCodecError("public live payload exceeds its fixed bound")
    return (
        b"".join(
            (
                _HEADER.pack(
                    PUBLIC_LIVE_CODEC_VERSION,
                    len(source),
                    len(stream_bytes),
                    len(event),
                    published_at_utc_ns,
                ),
                source,
                stream_bytes,
                event,
            )
        ),
        payload_bytes,
    )


def decode_public_live_envelope(header: bytes, payload: bytes) -> dict[str, object]:
    if not isinstance(header, bytes) or not isinstance(payload, bytes):
        raise PublicLiveCodecError("public live frame must contain bytes")
    if len(header) < _HEADER.size or len(payload) > _MAX_PAYLOAD_BYTES:
        raise PublicLiveCodecError("public live frame exceeds its fixed bounds")
    try:
        magic, source_size, stream_size, event_size, published = _HEADER.unpack_from(header)
    except StructError as error:
        raise PublicLiveCodecError("public live header is truncated") from error
    if magic != PUBLIC_LIVE_CODEC_VERSION:
        raise PublicLiveCodecError("public live codec version is unsupported")
    sizes = (source_size, stream_size, event_size)
    if any(size <= 0 or size > _MAX_TEXT_BYTES for size in sizes):
        raise PublicLiveCodecError("public live text field exceeds its fixed bound")
    if len(header) != _HEADER.size + sum(sizes):
        raise PublicLiveCodecError("public live header length is invalid")
    cursor = _HEADER.size
    try:
        source_id = header[cursor : cursor + source_size].decode("utf-8")
        cursor += source_size
        stream = header[cursor : cursor + stream_size].decode("utf-8")
        cursor += stream_size
        event_type = header[cursor : cursor + event_size].decode("utf-8")
        value = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise PublicLiveCodecError("public live frame cannot be decoded") from error
    if not isinstance(value, dict) or any(not isinstance(key, str) for key in value):
        raise PublicLiveCodecError("public live payload is not an object")
    # Hash the exact same canonical bytes in chunks. No second payload-sized
    # allocation, no extra JSON parse/serialization and no event-id change.
    before,after=_canonical_edges(source_id,stream,event_type)
    identity=hashlib.sha256(before)
    identity.update(payload)
    identity.update(after)
    prefix = "l2" if stream == "l2-book" else "bar"
    return {
        "event_type": event_type,
        "payload": value,
        "source_id": source_id,
        "stream": stream,
        "event_id": f"{prefix}-{identity.hexdigest()}",
        "published_at_utc_ns": published,
    }


def _canonical_identity(
    *, source_id: str, stream: str, event_type: str, payload_bytes: bytes
) -> bytes:
    return b"".join(
        (
            b'{"event_type":',
            _canonical_text(event_type),
            b',"payload":',
            payload_bytes,
            b',"source_id":',
            _canonical_text(source_id),
            b',"stream":',
            _canonical_text(stream),
            b"}",
        )
    )


@lru_cache(maxsize=1_024)
def _canonical_edges(source_id: str,stream: str,event_type: str) -> tuple[bytes,bytes]:
    # All arguments were validated against the 1024-byte text limit above.
    return (b'{"event_type":'+_canonical_text(event_type)+b',"payload":',
            b',"source_id":'+_canonical_text(source_id)+b',"stream":'+_canonical_text(stream)+b'}')


@lru_cache(maxsize=1_024)
def _canonical_text(value: str) -> bytes:
    """Cache bounded repeated identities such as qmt/l2-book/l2.book."""
    return json.dumps(
        value, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    ).encode("utf-8")


def _text_bytes(value: str) -> bytes:
    if not isinstance(value, str) or not value:
        raise PublicLiveCodecError("public live text field is invalid")
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError as error:
        raise PublicLiveCodecError("public live text field is invalid") from error
    if len(encoded) > _MAX_TEXT_BYTES:
        raise PublicLiveCodecError("public live text field exceeds its fixed bound")
    return encoded


__all__ = [
    "PUBLIC_LIVE_CODEC_VERSION",
    "PublicLiveCodecError",
    "decode_public_live_envelope",
    "encode_public_live_envelope",
]
