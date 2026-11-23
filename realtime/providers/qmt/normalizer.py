"""QMT raw callback normalization used outside the source callback hot path.

The JSON profile in this module is a versioned internal callback envelope.  It
does not claim to be a verified vendor field map; a production SDK binding must
freeze its callback into this lossless envelope before publishing it to workers.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from math import isfinite
from typing import Mapping

from realtime.streaming.contracts import (
    FeedKind,
    L2BookEvent,
    L2Update,
    PriceLevel,
    RawGap,
    RawInput,
    TradeInput,
)


QMT_CALLBACK_ENCODING = "qmt-json-lossless"
QMT_CALLBACK_FIELD_REVISION = "qmt-callback-envelope-v1"
_TRADE_FEEDS = frozenset((FeedKind.L1_TICK, FeedKind.L2_TRANSACTION))


class QmtNormalizationError(ValueError):
    """A frozen QMT callback cannot be mapped without guessing semantics."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class QmtNormalizedEvent:
    """Optional derived event produced from one exact frozen raw payload."""

    l2_update: L2Update | None = None
    l2_book_event: L2BookEvent | None = None
    trade: TradeInput | None = None


def normalize_qmt_callback(
    *,
    raw_payload: bytes,
    payload_encoding: str,
    feed_kind: FeedKind,
    _document=None,
) -> QmtNormalizedEvent:
    """Normalize the approved QMT callback envelope without modifying its bytes."""
    if payload_encoding != QMT_CALLBACK_ENCODING:
        raise QmtNormalizationError(
            "unsupported_encoding",
            f"QMT normalization requires {QMT_CALLBACK_ENCODING}",
        )
    try:
        document = (json.loads(raw_payload, parse_constant=_raise_non_finite)
                    if _document is None else _document)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
        raise QmtNormalizationError("invalid_json", "QMT raw payload is not strict UTF-8 JSON") from error
    if not isinstance(document, dict):
        raise QmtNormalizationError("invalid_root", "QMT raw payload must be a JSON object")

    declared_feed = document.get("feed_kind")
    if declared_feed is not None and declared_feed != feed_kind.value:
        raise QmtNormalizationError(
            "feed_mismatch",
            "QMT raw payload feed_kind does not match callback routing",
        )

    if feed_kind is FeedKind.L2_QUOTE:
        update = _l2_update(document)
        if update.operation != "snapshot":
            return QmtNormalizedEvent(l2_update=update)
        return QmtNormalizedEvent(
            l2_update=update,
            l2_book_event=L2BookEvent(
                event_time_ns=update.event_time_ns,
                kind="quote",
                bids=update.bids,
                asks=update.asks,
            ),
        )
    if feed_kind is FeedKind.L2_ORDER:
        if isinstance(document.get("operation"), str):
            return QmtNormalizedEvent(l2_update=_l2_update(document))
        vendor = document.get("vendor_payload")
        if document.get("derived_policy") == "raw_only" and not isinstance(vendor, Mapping):
            return QmtNormalizedEvent()
        return QmtNormalizedEvent(l2_book_event=_order_event(document))
    if feed_kind is FeedKind.L2_TRANSACTION:
        vendor = document.get("vendor_payload")
        book_event = (
            _transaction_event(document) if isinstance(vendor, Mapping) else None
        )
        return QmtNormalizedEvent(
            l2_book_event=book_event,
            # Shenzhen tradeFlag=3 is a cancellation, not a traded print.
            # Keep the raw fact and book mutation, but never count it in bars.
            trade=None if book_event is not None and book_event.trade_flag == 3 else _trade(document),
        )
    if feed_kind in _TRADE_FEEDS:
        if document.get("derived_policy") == "raw_only":
            return QmtNormalizedEvent()
        return QmtNormalizedEvent(trade=_trade(document))
    raise QmtNormalizationError("unsupported_feed", "QMT feed_kind has no approved normalizer")


def normalize_qmt_raw(raw: RawInput, *, _document=None) -> tuple[RawInput, RawGap | None]:
    """Normalize an already-published QMT fact inside a derived worker.

    The returned fact preserves the exact raw bytes and identity.  A mapping
    failure becomes explicit derived GAP evidence instead of rejecting or
    withdrawing the raw fact.
    """
    if raw.source_id != "qmt":
        raise QmtNormalizationError("source_mismatch", "QMT normalizer accepts only qmt facts")
    if (
        raw.l2_update is not None
        or raw.l2_book_event is not None
        or raw.trade is not None
    ):
        return raw, None
    if raw.metadata.get("normalization_status") == "failed":
        return raw, None
    try:
        normalized = normalize_qmt_callback(
            raw_payload=raw.raw_payload,
            payload_encoding=raw.payload_encoding,
            feed_kind=raw.feed_kind,
            _document=_document,
        )
    except QmtNormalizationError as error:
        return _normalized_raw(
            raw,
            status="failed",
            error_code=error.code,
        ), RawGap(
            source_id=raw.source_id,
            source_session_id=raw.source_session_id,
            source_generation=raw.source_generation,
            feed_kind=raw.feed_kind,
            symbol=raw.symbol,
            source_sequence_start=raw.source_sequence,
            source_sequence_end=raw.source_sequence,
            sequence_start=raw.feed_sequence,
            sequence_end=raw.feed_sequence,
            reason="callback_decode_failure",
            detected_at_utc_ns=raw.received_at_utc_ns,
        )
    return _normalized_raw(
        raw,
        l2_update=normalized.l2_update,
        l2_book_event=normalized.l2_book_event,
        trade=normalized.trade,
        status="normalized",
    ), None


def _normalized_raw(
    raw: RawInput,
    *,
    status: str,
    l2_update: L2Update | None = None,
    l2_book_event: L2BookEvent | None = None,
    trade: TradeInput | None = None,
    error_code: str | None = None,
) -> RawInput:
    """Build one normalized fact without dataclasses.replace reflection."""
    metadata = dict(raw.metadata)
    metadata["normalization_profile"] = "qmt-v1"
    metadata["normalization_status"] = status
    if error_code is not None:
        metadata["normalization_error_code"] = error_code
    return RawInput(
        source_id=raw.source_id,
        source_session_id=raw.source_session_id,
        source_generation=raw.source_generation,
        source_sequence=raw.source_sequence,
        feed_sequence=raw.feed_sequence,
        feed_kind=raw.feed_kind,
        symbol=raw.symbol,
        exchange=raw.exchange,
        received_at_utc_ns=raw.received_at_utc_ns,
        payload_encoding=raw.payload_encoding,
        raw_payload=raw.raw_payload,
        source_sdk_release=raw.source_sdk_release,
        source_field_schema_revision=raw.source_field_schema_revision,
        l2_update=l2_update,
        l2_book_event=l2_book_event,
        trade=trade,
        metadata=metadata,
    )


def _raise_non_finite(value: str) -> None:
    raise ValueError(f"non-finite JSON number: {value}")


def _l2_update(document: Mapping[str, object]) -> L2Update:
    operation = _required_text(document, "operation")
    event_time_ns = _non_negative_int(document, "event_time_ns")
    try:
        if operation == "snapshot":
            return L2Update(
                operation=operation,
                event_time_ns=event_time_ns,
                bids=_levels(document.get("bids", []), "bids"),
                asks=_levels(document.get("asks", []), "asks"),
            )
        if operation not in {"upsert", "delete"}:
            raise QmtNormalizationError(
                "unsupported_operation",
                "QMT L2 operation must be snapshot, upsert, or delete",
            )
        return L2Update(
            operation=operation,
            event_time_ns=event_time_ns,
            side=_required_text(document, "side"),
            price=_finite_number(document.get("price"), "price"),
            quantity=(
                _finite_number(document.get("quantity"), "quantity")
                if operation == "upsert"
                else None
            ),
        )
    except (TypeError, ValueError) as error:
        if isinstance(error, QmtNormalizationError):
            raise
        raise QmtNormalizationError("invalid_l2_fields", str(error)) from error


def _trade(document: Mapping[str, object]) -> TradeInput:
    try:
        vendor = document.get("vendor_payload")
        vendor_payload = vendor if isinstance(vendor, Mapping) else {}
        amount = document.get("amount", vendor_payload.get("amount"))
        price = document.get("price", vendor_payload.get("price"))
        # Never rescale the provider's volume.  The public bar contract retains
        # the exact source unit and only falls back to the legacy normalized key.
        quantity = document.get("quantity", vendor_payload.get("volume"))
        return TradeInput(
            event_time_ns=_non_negative_int(document, "event_time_ns"),
            price=_finite_number(price, "price"),
            quantity=_finite_number(quantity, "quantity"),
            amount=None if amount is None else _finite_number(amount, "amount"),
        )
    except (TypeError, ValueError) as error:
        if isinstance(error, QmtNormalizationError):
            raise
        raise QmtNormalizationError("invalid_trade_fields", str(error)) from error


def _order_event(document: Mapping[str, object]) -> L2BookEvent:
    vendor = _vendor_payload(document)
    try:
        return L2BookEvent(
            event_time_ns=_non_negative_int(document, "event_time_ns"),
            kind="order",
            order_id=_identifier(vendor.get("entrustNo"), "entrustNo"),
            direction=_integer(vendor.get("entrustDirection"), "entrustDirection"),
            order_type=_integer(vendor.get("entrustType"), "entrustType"),
            price=_finite_number(vendor.get("price"), "price"),
            quantity=_finite_number(vendor.get("volume"), "volume"),
        )
    except (TypeError, ValueError) as error:
        if isinstance(error, QmtNormalizationError):
            raise
        raise QmtNormalizationError("invalid_l2_order_fields", str(error)) from error


def _transaction_event(document: Mapping[str, object]) -> L2BookEvent:
    vendor = _vendor_payload(document)
    try:
        return L2BookEvent(
            event_time_ns=_non_negative_int(document, "event_time_ns"),
            kind="transaction",
            price=_finite_number(vendor.get("price"), "price"),
            quantity=_finite_number(vendor.get("volume"), "volume"),
            buy_order_id=_optional_identifier(vendor.get("buyNo"), "buyNo"),
            sell_order_id=_optional_identifier(vendor.get("sellNo"), "sellNo"),
            trade_flag=_integer(vendor.get("tradeFlag"), "tradeFlag"),
            trade_type=_integer(vendor.get("tradeType"), "tradeType"),
        )
    except (TypeError, ValueError) as error:
        if isinstance(error, QmtNormalizationError):
            raise
        raise QmtNormalizationError("invalid_l2_transaction_fields", str(error)) from error


def _vendor_payload(document: Mapping[str, object]) -> Mapping[str, object]:
    value = document.get("vendor_payload")
    if not isinstance(value, Mapping):
        raise QmtNormalizationError("missing_field", "vendor_payload must be an object")
    return value


def _integer(value: object, field_name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise QmtNormalizationError("missing_field", f"{field_name} must be an integer")
    return value


def _identifier(value: object, field_name: str) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise QmtNormalizationError("missing_field", f"{field_name} must be an identifier")
    normalized = str(value).strip()
    if not normalized or normalized == "0":
        raise QmtNormalizationError("missing_field", f"{field_name} must be non-zero")
    return normalized


def _optional_identifier(value: object, field_name: str) -> str | None:
    if value in (None, "", 0, "0"):
        return None
    return _identifier(value, field_name)


def _levels(value: object, field_name: str) -> tuple[PriceLevel, ...]:
    if not isinstance(value, list):
        raise QmtNormalizationError("invalid_l2_fields", f"{field_name} must be a list")
    levels: list[PriceLevel] = []
    for item in value:
        if not isinstance(item, dict):
            raise QmtNormalizationError(
                "invalid_l2_fields", f"{field_name} contains a non-object price level"
            )
        try:
            levels.append(
                PriceLevel(
                    price=_finite_number(item.get("price"), "price"),
                    quantity=_finite_number(item.get("quantity"), "quantity"),
                )
            )
        except (TypeError, ValueError) as error:
            raise QmtNormalizationError("invalid_l2_fields", str(error)) from error
    return tuple(levels)


def _required_text(document: Mapping[str, object], field_name: str) -> str:
    value = document.get(field_name)
    if not isinstance(value, str) or not value.strip():
        raise QmtNormalizationError("missing_field", f"{field_name} must be non-empty text")
    return value


def _non_negative_int(document: Mapping[str, object], field_name: str) -> int:
    value = document.get(field_name)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise QmtNormalizationError(
            "missing_field", f"{field_name} must be a non-negative integer"
        )
    return value


def _finite_number(value: object, field_name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise QmtNormalizationError("missing_field", f"{field_name} must be numeric")
    normalized = float(value)
    if not isfinite(normalized):
        raise QmtNormalizationError("invalid_number", f"{field_name} must be finite")
    return normalized


__all__ = [
    "QMT_CALLBACK_ENCODING",
    "QMT_CALLBACK_FIELD_REVISION",
    "QmtNormalizationError",
    "QmtNormalizedEvent",
    "normalize_qmt_callback",
    "normalize_qmt_raw",
]
