"""Strict JSON codec for source-neutral facts crossing the local IPC boundary."""

from __future__ import annotations

import base64
from hashlib import sha256
from math import isfinite
from struct import Struct, error as StructError
from typing import Mapping

from realtime.streaming.contracts import (
    FeedKind,
    L2Update,
    PriceLevel,
    RawGap,
    RawInput,
    TradeInput,
)


class FactCodecError(ValueError):
    """An IPC fact is malformed or has an unsupported contract version."""


FACT_CODEC_VERSION = "realtime_fact_ipc.v1"
LIVE_FACT_CODEC_VERSION = b"RTF2"
_LIVE_FRAME = 1
_LIVE_GAP = 2
_U8 = Struct(">B")
_U16 = Struct(">H")
_U64 = Struct(">Q")
_I64 = Struct(">q")
_F64 = Struct(">d")
_FEED_TO_CODE = {
    FeedKind.L1_TICK: 1,
    FeedKind.L2_QUOTE: 2,
    FeedKind.L2_ORDER: 3,
    FeedKind.L2_TRANSACTION: 4,
}
_CODE_TO_FEED = {value: key for key, value in _FEED_TO_CODE.items()}


def encode_fact(fact: RawInput | RawGap) -> dict[str, object]:
    if isinstance(fact, RawGap):
        return {
            "version": FACT_CODEC_VERSION,
            "kind": "gap",
            "source_id": fact.source_id,
            **fact.raw_message(),
        }
    l2 = None
    if fact.l2_update is not None:
        l2 = {
            "operation": fact.l2_update.operation,
            "event_time_ns": fact.l2_update.event_time_ns,
            "bids": [level.as_message() for level in fact.l2_update.bids],
            "asks": [level.as_message() for level in fact.l2_update.asks],
            "side": fact.l2_update.side,
            "price": fact.l2_update.price,
            "quantity": fact.l2_update.quantity,
        }
    trade = None
    if fact.trade is not None:
        trade = {
            "event_time_ns": fact.trade.event_time_ns,
            "price": fact.trade.price,
            "quantity": fact.trade.quantity,
            "amount": fact.trade.amount,
        }
    return {
        "version": FACT_CODEC_VERSION,
        "kind": "frame",
        "source_id": fact.source_id,
        **fact.raw_message(),
        "l2_update": l2,
        "trade": trade,
    }


def decode_fact(document: Mapping[str, object]) -> RawInput | RawGap:
    if document.get("version") != FACT_CODEC_VERSION:
        raise FactCodecError("IPC fact version is unsupported")
    try:
        kind = _text(document, "kind")
        source_id = _text(document, "source_id")
        feed_kind = FeedKind(_text(document, "feed_kind"))
        if kind == "gap":
            symbol = document.get("symbol")
            if symbol is not None and not isinstance(symbol, str):
                raise FactCodecError("IPC GAP symbol is invalid")
            return RawGap(
                source_id=source_id,
                source_session_id=_text(document, "source_session_id"),
                source_generation=_positive_int(document, "source_generation"),
                feed_kind=feed_kind,
                symbol=symbol,
                source_sequence_start=_positive_int(document, "source_sequence_start"),
                source_sequence_end=_positive_int(document, "source_sequence_end"),
                sequence_start=_positive_int(document, "sequence_start"),
                sequence_end=_positive_int(document, "sequence_end"),
                reason=_text(document, "reason"),
                detected_at_utc_ns=_non_negative_int(document, "detected_at_utc_ns"),
            )
        if kind != "frame":
            raise FactCodecError("IPC fact kind is unsupported")
        raw_payload = base64.b64decode(
            _text(document, "raw_payload_base64"), validate=True
        )
        metadata = document.get("metadata")
        if not isinstance(metadata, dict) or any(not isinstance(key, str) for key in metadata):
            raise FactCodecError("IPC fact metadata is invalid")
        return RawInput(
            source_id=source_id,
            source_session_id=_text(document, "source_session_id"),
            source_generation=_positive_int(document, "source_generation"),
            source_sequence=_positive_int(document, "source_sequence"),
            feed_sequence=_positive_int(document, "feed_sequence"),
            feed_kind=feed_kind,
            symbol=_text(document, "symbol"),
            exchange=_text(document, "exchange"),
            received_at_utc_ns=_non_negative_int(document, "received_at_utc_ns"),
            payload_encoding=_text(document, "payload_encoding"),
            raw_payload=raw_payload,
            source_sdk_release=_text(document, "source_sdk_release"),
            source_field_schema_revision=_text(
                document, "source_field_schema_revision"
            ),
            l2_update=_decode_l2(document.get("l2_update")),
            trade=_decode_trade(document.get("trade")),
            metadata=metadata,
        )
    except (KeyError, TypeError, ValueError) as error:
        if isinstance(error, FactCodecError):
            raise
        raise FactCodecError("IPC fact cannot be decoded") from error


def encode_live_fact(fact: RawInput | RawGap) -> tuple[bytes, bytes]:
    """Encode a raw live fact as a fixed binary header plus original bytes."""
    try:
        prefix = LIVE_FACT_CODEC_VERSION + _U8.pack(
            _LIVE_GAP if isinstance(fact, RawGap) else _LIVE_FRAME
        ) + _U8.pack(_FEED_TO_CODE[fact.feed_kind])
        common = (
            _pack_text(fact.source_id)
            + _pack_text(fact.source_session_id)
            + _pack_u64(fact.source_generation)
        )
        if isinstance(fact, RawGap):
            header = b"".join(
                (
                    prefix,
                    common,
                    _pack_optional_text(fact.symbol),
                    _pack_u64(fact.source_sequence_start),
                    _pack_u64(fact.source_sequence_end),
                    _pack_u64(fact.sequence_start),
                    _pack_u64(fact.sequence_end),
                    _pack_text(fact.reason),
                    _pack_u64(fact.detected_at_utc_ns),
                )
            )
            return header, b""
        if fact.l2_update is not None or fact.trade is not None:
            raise FactCodecError("live raw transport cannot carry derived objects")
        header = b"".join(
            (
                prefix,
                common,
                _pack_u64(fact.source_sequence),
                _pack_u64(fact.feed_sequence),
                _pack_u64(fact.received_at_utc_ns),
                _pack_text(fact.symbol),
                _pack_text(fact.exchange),
                _pack_text(fact.payload_encoding),
                _pack_text(fact.source_sdk_release),
                _pack_text(fact.source_field_schema_revision),
                _pack_metadata(fact.metadata),
                sha256(fact.raw_payload).digest(),
            )
        )
        return header, fact.raw_payload
    except (KeyError, StructError, OverflowError, UnicodeEncodeError) as error:
        if isinstance(error, FactCodecError):
            raise
        raise FactCodecError("live fact cannot be encoded") from error


def decode_live_fact(header: bytes, payload: bytes) -> RawInput | RawGap:
    """Decode and checksum one raw live multipart fact without Base64."""
    if not isinstance(header, bytes) or not isinstance(payload, bytes):
        raise FactCodecError("live fact header and payload must be bytes")
    reader = _BinaryReader(header)
    try:
        if reader.take(len(LIVE_FACT_CODEC_VERSION)) != LIVE_FACT_CODEC_VERSION:
            raise FactCodecError("live fact version is unsupported")
        kind = reader.u8()
        try:
            feed_kind = _CODE_TO_FEED[reader.u8()]
        except KeyError as error:
            raise FactCodecError("live fact feed code is unsupported") from error
        source_id = reader.text()
        source_session_id = reader.text()
        source_generation = reader.u64()
        if kind == _LIVE_GAP:
            if payload:
                raise FactCodecError("live GAP must not carry a binary payload")
            fact: RawInput | RawGap = RawGap(
                source_id=source_id,
                source_session_id=source_session_id,
                source_generation=source_generation,
                feed_kind=feed_kind,
                symbol=reader.optional_text(),
                source_sequence_start=reader.u64(),
                source_sequence_end=reader.u64(),
                sequence_start=reader.u64(),
                sequence_end=reader.u64(),
                reason=reader.text(),
                detected_at_utc_ns=reader.u64(),
            )
        elif kind == _LIVE_FRAME:
            fact = RawInput(
                source_id=source_id,
                source_session_id=source_session_id,
                source_generation=source_generation,
                source_sequence=reader.u64(),
                feed_sequence=reader.u64(),
                received_at_utc_ns=reader.u64(),
                feed_kind=feed_kind,
                symbol=reader.text(),
                exchange=reader.text(),
                payload_encoding=reader.text(),
                source_sdk_release=reader.text(),
                source_field_schema_revision=reader.text(),
                metadata=reader.metadata(),
                raw_payload=payload,
            )
            expected_hash = reader.take(32)
            if sha256(payload).digest() != expected_hash:
                raise FactCodecError("live fact payload checksum does not match")
        else:
            raise FactCodecError("live fact kind is unsupported")
        reader.finish()
        return fact
    except (UnicodeDecodeError, StructError, TypeError, ValueError) as error:
        if isinstance(error, FactCodecError):
            raise
        raise FactCodecError("live fact cannot be decoded") from error


def fact_idempotency_key(fact: RawInput | RawGap) -> str:
    if isinstance(fact, RawGap):
        return (
            f"gap:{fact.source_id}:{fact.source_session_id}:{fact.source_generation}:"
            f"{fact.feed_kind.value}:{fact.symbol or '*'}:{fact.source_sequence_start}:"
            f"{fact.source_sequence_end}:{fact.sequence_start}:{fact.sequence_end}"
        )
    return (
        f"frame:{fact.source_id}:{fact.source_session_id}:{fact.source_generation}:"
        f"{fact.source_sequence}:{fact.feed_kind.value}:{fact.feed_sequence}"
    )


def _decode_l2(value: object) -> L2Update | None:
    if value is None:
        return None
    if not isinstance(value, dict):
        raise FactCodecError("IPC L2 update is invalid")
    bids = _levels(value.get("bids"))
    asks = _levels(value.get("asks"))
    return L2Update(
        operation=_text(value, "operation"),
        event_time_ns=_non_negative_int(value, "event_time_ns"),
        bids=bids,
        asks=asks,
        side=value.get("side"),
        price=value.get("price"),
        quantity=value.get("quantity"),
    )


def _decode_trade(value: object) -> TradeInput | None:
    if value is None:
        return None
    if not isinstance(value, dict):
        raise FactCodecError("IPC trade is invalid")
    return TradeInput(
        event_time_ns=_non_negative_int(value, "event_time_ns"),
        price=float(value["price"]),
        quantity=float(value["quantity"]),
        amount=None if value.get("amount") is None else float(value["amount"]),
    )


def _levels(value: object) -> tuple[PriceLevel, ...]:
    if not isinstance(value, list) or any(not isinstance(item, dict) for item in value):
        raise FactCodecError("IPC L2 levels are invalid")
    return tuple(
        PriceLevel(price=float(item["price"]), quantity=float(item["quantity"]))
        for item in value
    )


def _text(value: Mapping[str, object], key: str) -> str:
    item = value[key]
    if not isinstance(item, str) or not item:
        raise FactCodecError(f"IPC fact {key} is invalid")
    return item


def _positive_int(value: Mapping[str, object], key: str) -> int:
    item = value[key]
    if not isinstance(item, int) or isinstance(item, bool) or item <= 0:
        raise FactCodecError(f"IPC fact {key} is invalid")
    return item


def _non_negative_int(value: Mapping[str, object], key: str) -> int:
    item = value[key]
    if not isinstance(item, int) or isinstance(item, bool) or item < 0:
        raise FactCodecError(f"IPC fact {key} is invalid")
    return item


def _pack_u64(value: int) -> bytes:
    if not isinstance(value, int) or isinstance(value, bool) or not 0 <= value < 2**64:
        raise FactCodecError("live fact integer is outside unsigned 64-bit range")
    return _U64.pack(value)


def _pack_text(value: str) -> bytes:
    if not isinstance(value, str):
        raise FactCodecError("live fact text field is invalid")
    encoded = value.encode("utf-8")
    if len(encoded) >= 0xFFFF:
        raise FactCodecError("live fact text field exceeds its fixed bound")
    return _U16.pack(len(encoded)) + encoded


def _pack_optional_text(value: str | None) -> bytes:
    return _U16.pack(0xFFFF) if value is None else _pack_text(value)


def _pack_metadata(metadata: Mapping[str, str | int | float | bool | None]) -> bytes:
    if not isinstance(metadata, Mapping):
        raise FactCodecError("live fact metadata is invalid")
    if len(metadata) > 0xFFFF:
        raise FactCodecError("live fact metadata exceeds its fixed bound")
    if any(not isinstance(key, str) for key in metadata):
        raise FactCodecError("live fact metadata key is invalid")
    parts = [_U16.pack(len(metadata))]
    for key in sorted(metadata):
        value = metadata[key]
        parts.append(_pack_text(key))
        if value is None:
            parts.append(_U8.pack(0))
        elif isinstance(value, bool):
            parts.extend((_U8.pack(4), _U8.pack(int(value))))
        elif isinstance(value, str):
            parts.extend((_U8.pack(1), _pack_text(value)))
        elif isinstance(value, int):
            if not -(2**63) <= value < 2**63:
                raise FactCodecError("live fact metadata integer is outside signed 64-bit range")
            parts.extend((_U8.pack(2), _I64.pack(value)))
        elif isinstance(value, float) and isfinite(value):
            parts.extend((_U8.pack(3), _F64.pack(value)))
        else:
            raise FactCodecError("live fact metadata value is unsupported")
    return b"".join(parts)


class _BinaryReader:
    def __init__(self, document: bytes) -> None:
        self._document = document
        self._offset = 0

    def take(self, size: int) -> bytes:
        end = self._offset + size
        if size < 0 or end > len(self._document):
            raise FactCodecError("live fact binary header is truncated")
        value = self._document[self._offset:end]
        self._offset = end
        return value

    def u8(self) -> int:
        return _U8.unpack(self.take(_U8.size))[0]

    def u16(self) -> int:
        return _U16.unpack(self.take(_U16.size))[0]

    def u64(self) -> int:
        return _U64.unpack(self.take(_U64.size))[0]

    def text(self) -> str:
        size = self.u16()
        if size == 0xFFFF:
            raise FactCodecError("required live fact text is absent")
        return self.take(size).decode("utf-8")

    def optional_text(self) -> str | None:
        size = self.u16()
        return None if size == 0xFFFF else self.take(size).decode("utf-8")

    def metadata(self) -> dict[str, str | int | float | bool | None]:
        result: dict[str, str | int | float | bool | None] = {}
        for _ in range(self.u16()):
            key = self.text()
            if key in result:
                raise FactCodecError("live fact metadata contains a duplicate key")
            kind = self.u8()
            if kind == 0:
                value: str | int | float | bool | None = None
            elif kind == 1:
                value = self.text()
            elif kind == 2:
                value = _I64.unpack(self.take(_I64.size))[0]
            elif kind == 3:
                value = _F64.unpack(self.take(_F64.size))[0]
                if not isfinite(value):
                    raise FactCodecError("live fact metadata float is not finite")
            elif kind == 4:
                encoded = self.u8()
                if encoded not in {0, 1}:
                    raise FactCodecError("live fact metadata boolean is invalid")
                value = bool(encoded)
            else:
                raise FactCodecError("live fact metadata type is unsupported")
            result[key] = value
        return result

    def finish(self) -> None:
        if self._offset != len(self._document):
            raise FactCodecError("live fact binary header has trailing bytes")


__all__ = [
    "FACT_CODEC_VERSION",
    "LIVE_FACT_CODEC_VERSION",
    "FactCodecError",
    "decode_fact",
    "decode_live_fact",
    "encode_fact",
    "encode_live_fact",
    "fact_idempotency_key",
]
