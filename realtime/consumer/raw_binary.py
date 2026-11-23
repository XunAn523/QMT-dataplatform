"""Bounded binary WebSocket wire contract for public raw facts.

The frame keeps routing, lineage, and integrity metadata in a small JSON header
while carrying the exact provider bytes without Base64 conversion.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from struct import Struct
from typing import Any, Mapping


RAW_BINARY_CONTRACT = "realtime_raw_ws_binary.v1"
_MAGIC = b"DPRW"
_VERSION = 1
_PREFIX = Struct(">4sBI")
DEFAULT_MAX_HEADER_BYTES = 65_536
DEFAULT_MAX_PAYLOAD_BYTES = 1_048_576


class RawBinaryFrameError(ValueError):
    """A raw WebSocket binary frame is malformed or outside fixed bounds."""


@dataclass(frozen=True)
class RawBinaryFrame:
    envelope: Mapping[str, Any]
    raw_payload: bytes


def encode_raw_binary_frame(
    envelope: Mapping[str, Any],
    *,
    max_header_bytes: int = DEFAULT_MAX_HEADER_BYTES,
    max_payload_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
) -> bytes:
    """Encode one internal raw.frame envelope into one WebSocket bytes message."""
    if envelope.get("event_type") != "raw.frame" or envelope.get("stream") != "raw":
        raise RawBinaryFrameError("binary raw frame requires a raw.frame envelope")
    raw_payload = envelope.get("_raw_payload_bytes")
    payload = envelope.get("payload")
    if not isinstance(raw_payload, bytes) or not isinstance(payload, Mapping):
        raise RawBinaryFrameError("binary raw frame payload is unavailable")
    if len(raw_payload) > max_payload_bytes:
        raise RawBinaryFrameError("binary raw payload exceeds its fixed bound")
    expected_hash = payload.get("payload_hash_sha256")
    if (
        not isinstance(expected_hash, str)
        or hashlib.sha256(raw_payload).hexdigest() != expected_hash
    ):
        raise RawBinaryFrameError("binary raw payload hash does not match")
    header = {key: value for key, value in envelope.items() if key != "_raw_payload_bytes"}
    header["binary_contract"] = RAW_BINARY_CONTRACT
    header["payload"] = {
        **dict(payload),
        "raw_payload_length": len(raw_payload),
    }
    try:
        encoded_header = json.dumps(
            header,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise RawBinaryFrameError("binary raw header is not finite JSON") from error
    if not encoded_header or len(encoded_header) > max_header_bytes:
        raise RawBinaryFrameError("binary raw header exceeds its fixed bound")
    return _PREFIX.pack(_MAGIC, _VERSION, len(encoded_header)) + encoded_header + raw_payload


def decode_raw_binary_frame(
    frame: bytes,
    *,
    max_header_bytes: int = DEFAULT_MAX_HEADER_BYTES,
    max_payload_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
) -> RawBinaryFrame:
    """Decode and integrity-check one raw WebSocket bytes message."""
    if not isinstance(frame, bytes) or len(frame) < _PREFIX.size:
        raise RawBinaryFrameError("binary raw frame is truncated")
    magic, version, header_size = _PREFIX.unpack(frame[: _PREFIX.size])
    if magic != _MAGIC or version != _VERSION:
        raise RawBinaryFrameError("binary raw frame contract is unsupported")
    if header_size <= 0 or header_size > max_header_bytes:
        raise RawBinaryFrameError("binary raw header exceeds its fixed bound")
    payload_offset = _PREFIX.size + header_size
    if payload_offset > len(frame):
        raise RawBinaryFrameError("binary raw header is truncated")
    raw_payload = frame[payload_offset:]
    if len(raw_payload) > max_payload_bytes:
        raise RawBinaryFrameError("binary raw payload exceeds its fixed bound")
    try:
        header = json.loads(frame[_PREFIX.size:payload_offset])
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise RawBinaryFrameError("binary raw header is not valid JSON") from error
    if (
        not isinstance(header, dict)
        or header.get("binary_contract") != RAW_BINARY_CONTRACT
        or header.get("event_type") != "raw.frame"
        or header.get("stream") != "raw"
        or not isinstance(header.get("payload"), dict)
    ):
        raise RawBinaryFrameError("binary raw header contract is invalid")
    payload = header["payload"]
    declared_size = payload.pop("raw_payload_length", None)
    expected_hash = payload.get("payload_hash_sha256")
    if declared_size != len(raw_payload):
        raise RawBinaryFrameError("binary raw payload length does not match")
    if (
        not isinstance(expected_hash, str)
        or hashlib.sha256(raw_payload).hexdigest() != expected_hash
    ):
        raise RawBinaryFrameError("binary raw payload hash does not match")
    header.pop("binary_contract")
    return RawBinaryFrame(envelope=header, raw_payload=raw_payload)


__all__ = [
    "DEFAULT_MAX_HEADER_BYTES",
    "DEFAULT_MAX_PAYLOAD_BYTES",
    "RAW_BINARY_CONTRACT",
    "RawBinaryFrame",
    "RawBinaryFrameError",
    "decode_raw_binary_frame",
    "encode_raw_binary_frame",
]
