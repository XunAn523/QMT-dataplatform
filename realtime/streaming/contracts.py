"""Stable, source-neutral contracts used behind the fixed real-time WS names.

These dataclasses deliberately carry source identity and payload lineage but never
import a market SDK. Vendor adapters convert callbacks into these values before
they enter the source-isolated stream service.
"""

from __future__ import annotations

import base64
from hashlib import sha256
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Mapping


class RealtimeContractError(ValueError):
    """A public stream input or subscription violates a stable contract."""


class StreamKind(StrEnum):
    RAW = "raw"
    L2_BOOK = "l2-book"
    BARS = "bars"


class FeedKind(StrEnum):
    L1_TICK = "l1_tick"
    L2_QUOTE = "l2_quote"
    L2_ORDER = "l2_order"
    L2_TRANSACTION = "l2_transaction"


class SourceActivationReason(StrEnum):
    """Auditable causes that must create a fresh source generation."""

    SDK_CONNECT = "sdk_connect"
    SDK_RECONNECT = "sdk_reconnect"
    SUBSCRIPTION_CHANGE = "subscription_change"
    FIELD_SCHEMA_CHANGE = "field_schema_change"
    CONTROLLED_SWITCH = "controlled_switch"


BAR_PERIODS_SECONDS: Mapping[str, int] = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
    "30m": 1_800,
    "60m": 3_600,
}


def _required_text(value: str, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise RealtimeContractError(f"{field_name} must be non-empty text")
    return value


def _positive_int(value: int, field_name: str) -> int:
    if not isinstance(value, int) or value <= 0:
        raise RealtimeContractError(f"{field_name} must be a positive integer")
    return value


@dataclass(frozen=True)
class PriceLevel:
    """One normalized price level; source units are fixed by its capability."""

    price: float
    quantity: float

    def __post_init__(self) -> None:
        if self.price <= 0:
            raise RealtimeContractError("price must be positive")
        if self.quantity < 0:
            raise RealtimeContractError("quantity must not be negative")

    def as_message(self) -> dict[str, float]:
        return {"price": self.price, "quantity": self.quantity}


@dataclass(frozen=True)
class L2Update:
    """A source adapter's normalized L2 snapshot or one-level book mutation."""

    operation: str
    event_time_ns: int
    bids: tuple[PriceLevel, ...] = ()
    asks: tuple[PriceLevel, ...] = ()
    side: str | None = None
    price: float | None = None
    quantity: float | None = None

    def __post_init__(self) -> None:
        if self.operation not in {"snapshot", "upsert", "delete"}:
            raise RealtimeContractError("L2 operation must be snapshot, upsert, or delete")
        if not isinstance(self.event_time_ns, int) or self.event_time_ns < 0:
            raise RealtimeContractError("event_time_ns must be a non-negative integer")
        if self.operation == "snapshot":
            if self.side is not None or self.price is not None or self.quantity is not None:
                raise RealtimeContractError("snapshot cannot contain a one-level mutation")
            return
        if self.bids or self.asks:
            raise RealtimeContractError("one-level L2 mutation cannot contain snapshot levels")
        if self.side not in {"bid", "ask"}:
            raise RealtimeContractError("one-level L2 mutation side must be bid or ask")
        if self.price is None or self.price <= 0:
            raise RealtimeContractError("one-level L2 mutation price must be positive")
        if self.operation == "upsert" and (self.quantity is None or self.quantity <= 0):
            raise RealtimeContractError("upsert quantity must be positive")
        if self.operation == "delete" and self.quantity is not None:
            raise RealtimeContractError("delete cannot contain quantity")


@dataclass(frozen=True)
class L2BookEvent:
    """One normalized QMT event that advances the live ten-level book."""

    event_time_ns: int
    kind: str
    bids: tuple[PriceLevel, ...] = ()
    asks: tuple[PriceLevel, ...] = ()
    order_id: str | None = None
    direction: int | None = None
    order_type: int | None = None
    price: float | None = None
    quantity: float | None = None
    buy_order_id: str | None = None
    sell_order_id: str | None = None
    trade_flag: int | None = None
    trade_type: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.event_time_ns, int) or self.event_time_ns < 0:
            raise RealtimeContractError("L2 book event_time_ns must be non-negative")
        if self.kind not in {"quote", "order", "transaction"}:
            raise RealtimeContractError("L2 book event kind is unsupported")
        if self.kind == "quote":
            if any(
                value is not None
                for value in (
                    self.order_id,
                    self.direction,
                    self.order_type,
                    self.price,
                    self.quantity,
                    self.buy_order_id,
                    self.sell_order_id,
                    self.trade_flag,
                    self.trade_type,
                )
            ):
                raise RealtimeContractError("L2 quote cannot contain order fields")
            return
        if self.bids or self.asks:
            raise RealtimeContractError("L2 order/transaction cannot contain quote levels")
        # SZ cancellation identifies an order, not a traded price. Keep its
        # vendor zero unchanged; the fitter uses the matched order's price.
        zero_price_cancel = self.kind == "transaction" and self.trade_flag == 3 and self.price == 0
        # QMT can omit the explicit price for best-five IOC (4) and own-best
        # (6) orders. Accept the fact; the fitter must not invent its price.
        zero_price_implicit_order = (
            self.kind == "order" and self.order_type in (4, 6)
            and self.direction in {1, 2} and self.price == 0
        )
        if self.price is None or (self.price <= 0 and not (zero_price_cancel or zero_price_implicit_order)):
            raise RealtimeContractError("L2 order/transaction price must be positive")
        if self.quantity is None or self.quantity <= 0:
            raise RealtimeContractError("L2 order/transaction quantity must be positive")
        if self.kind == "order":
            if not self.order_id:
                raise RealtimeContractError("L2 order requires order_id")
            if self.direction not in {1, 2, 3, 4}:
                raise RealtimeContractError("L2 order direction is unsupported")
            if self.order_type is None or not 0 <= self.order_type <= 7:
                raise RealtimeContractError("L2 order type is unsupported")
            return
        if self.trade_flag not in {0, 1, 2, 3}:
            raise RealtimeContractError("L2 transaction flag is unsupported")
        if self.trade_type is None or not 0 <= self.trade_type <= 7:
            raise RealtimeContractError("L2 transaction type is unsupported")
        if not self.buy_order_id and not self.sell_order_id:
            raise RealtimeContractError("L2 transaction requires an order reference")


@dataclass(frozen=True)
class TradeInput:
    """A source-normalized trade used as the declared input of real-time bars."""

    event_time_ns: int
    price: float
    quantity: float
    amount: float | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.event_time_ns, int) or self.event_time_ns < 0:
            raise RealtimeContractError("event_time_ns must be a non-negative integer")
        if self.price <= 0 or self.quantity <= 0:
            raise RealtimeContractError("trade price and quantity must be positive")
        if self.amount is not None and self.amount < 0:
            raise RealtimeContractError("trade amount must not be negative")


@dataclass(frozen=True)
class RawInput:
    """Lossless source input after an adapter has frozen one provider event."""

    source_id: str
    source_session_id: str
    source_generation: int
    source_sequence: int
    feed_sequence: int
    feed_kind: FeedKind
    symbol: str
    exchange: str
    received_at_utc_ns: int
    payload_encoding: str
    raw_payload: bytes
    source_sdk_release: str
    source_field_schema_revision: str
    l2_update: L2Update | None = None
    l2_book_event: L2BookEvent | None = None
    trade: TradeInput | None = None
    metadata: Mapping[str, str | int | float | bool | None] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _required_text(self.source_id, "source_id")
        _required_text(self.source_session_id, "source_session_id")
        _positive_int(self.source_generation, "source_generation")
        _positive_int(self.source_sequence, "source_sequence")
        _positive_int(self.feed_sequence, "feed_sequence")
        _required_text(self.symbol, "symbol")
        _required_text(self.exchange, "exchange")
        _required_text(self.payload_encoding, "payload_encoding")
        _required_text(self.source_sdk_release, "source_sdk_release")
        _required_text(self.source_field_schema_revision, "source_field_schema_revision")
        if not isinstance(self.received_at_utc_ns, int) or self.received_at_utc_ns < 0:
            raise RealtimeContractError("received_at_utc_ns must be a non-negative integer")
        if not isinstance(self.raw_payload, bytes):
            raise RealtimeContractError("raw_payload must be bytes")
        if self.l2_update is not None and self.feed_kind not in {
            FeedKind.L2_QUOTE,
            FeedKind.L2_ORDER,
            FeedKind.L2_TRANSACTION,
        }:
            raise RealtimeContractError("only L2 feeds can carry l2_update")
        if self.l2_book_event is not None and self.feed_kind not in {
            FeedKind.L2_QUOTE,
            FeedKind.L2_ORDER,
            FeedKind.L2_TRANSACTION,
        }:
            raise RealtimeContractError("only L2 feeds can carry l2_book_event")

    def raw_message(self) -> dict[str, object]:
        return {
            **self.raw_header_message(),
            "raw_payload_base64": base64.b64encode(self.raw_payload).decode("ascii"),
        }

    def raw_header_message(self) -> dict[str, object]:
        """Return public raw metadata without encoding the original payload bytes."""
        return {
            "source_session_id": self.source_session_id,
            "source_generation": self.source_generation,
            "source_sequence": self.source_sequence,
            "feed_sequence": self.feed_sequence,
            "feed_kind": self.feed_kind.value,
            "symbol": self.symbol,
            "exchange": self.exchange,
            "received_at_utc_ns": self.received_at_utc_ns,
            "payload_encoding": self.payload_encoding,
            "payload_hash_sha256": sha256(self.raw_payload).hexdigest(),
            "source_sdk_release": self.source_sdk_release,
            "source_field_schema_revision": self.source_field_schema_revision,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class RawGap:
    """An explicit loss interval; it is published to raw and propagated to derivations."""

    source_id: str
    source_session_id: str
    source_generation: int
    feed_kind: FeedKind
    symbol: str | None
    source_sequence_start: int
    source_sequence_end: int
    sequence_start: int
    sequence_end: int
    reason: str
    detected_at_utc_ns: int
    transport_topic: str | None = None
    producer_replica_id: str | None = None
    producer_boot_epoch: str | None = None

    def __post_init__(self) -> None:
        _required_text(self.source_id, "source_id")
        _required_text(self.source_session_id, "source_session_id")
        _positive_int(self.source_generation, "source_generation")
        _positive_int(self.source_sequence_start, "source_sequence_start")
        _positive_int(self.source_sequence_end, "source_sequence_end")
        _positive_int(self.sequence_start, "sequence_start")
        _positive_int(self.sequence_end, "sequence_end")
        _required_text(self.reason, "reason")
        if self.source_sequence_end < self.source_sequence_start:
            raise RealtimeContractError(
                "gap source_sequence_end cannot precede source_sequence_start"
            )
        if self.sequence_end < self.sequence_start:
            raise RealtimeContractError("gap sequence_end cannot precede sequence_start")
        if self.symbol is not None:
            _required_text(self.symbol, "symbol")
        if not isinstance(self.detected_at_utc_ns, int) or self.detected_at_utc_ns < 0:
            raise RealtimeContractError("detected_at_utc_ns must be a non-negative integer")
        transport_identity = (
            self.transport_topic,
            self.producer_replica_id,
            self.producer_boot_epoch,
        )
        if any(value is not None for value in transport_identity):
            if not all(isinstance(value, str) and value for value in transport_identity):
                raise RealtimeContractError(
                    "transport GAP evidence must provide topic, replica, and boot epoch"
                )

    def raw_message(self) -> dict[str, object]:
        message = {
            "source_session_id": self.source_session_id,
            "source_generation": self.source_generation,
            "feed_kind": self.feed_kind.value,
            "symbol": self.symbol,
            "source_sequence_start": self.source_sequence_start,
            "source_sequence_end": self.source_sequence_end,
            "sequence_start": self.sequence_start,
            "sequence_end": self.sequence_end,
            "reason": self.reason,
            "detected_at_utc_ns": self.detected_at_utc_ns,
        }
        if self.transport_topic is not None:
            message.update(
                {
                    "transport_topic": self.transport_topic,
                    "producer_replica_id": self.producer_replica_id,
                    "producer_boot_epoch": self.producer_boot_epoch,
                }
            )
        return message


@dataclass(frozen=True)
class SubscriptionRequest:
    """A consumer's bounded, source-fixed selection for one stable WS stream."""

    source_id: str
    stream: StreamKind
    symbols: tuple[str, ...]
    feeds: tuple[FeedKind, ...] = ()
    depth: int | None = None
    periods: tuple[str, ...] = ()
    resume_from: str | None = None
    encoding: str = "json"
    request_id: str | None = None

    def __post_init__(self) -> None:
        _required_text(self.source_id, "source_id")
        if not self.symbols or any(not isinstance(symbol, str) or not symbol for symbol in self.symbols):
            raise RealtimeContractError("symbols must contain at least one non-empty symbol")
        if len(set(self.symbols)) != len(self.symbols):
            raise RealtimeContractError("symbols must be unique")
        if self.stream is StreamKind.RAW and not self.feeds:
            raise RealtimeContractError("raw subscription requires at least one feed")
        if self.stream is not StreamKind.RAW and self.feeds:
            raise RealtimeContractError("only raw subscription accepts feeds")
        if self.stream is StreamKind.L2_BOOK:
            if self.depth != 10:
                raise RealtimeContractError("l2-book subscription requires depth=10")
        elif self.depth is not None:
            raise RealtimeContractError("only l2-book subscription accepts depth")
        if self.stream is StreamKind.BARS:
            if not self.periods or any(period not in BAR_PERIODS_SECONDS for period in self.periods):
                raise RealtimeContractError("bars subscription requires supported periods")
        elif self.periods:
            raise RealtimeContractError("only bars subscription accepts periods")
        if self.resume_from is not None:
            _required_text(self.resume_from, "resume_from")
            raise RealtimeContractError(
                f"{self.stream.value} does not support resume_from; use the cold query API"
            )
        if self.encoding not in {"json", "binary"}:
            raise RealtimeContractError("encoding must be json or binary")
        if self.stream is not StreamKind.RAW and self.encoding != "json":
            raise RealtimeContractError("only raw subscription accepts binary encoding")
        if self.request_id is not None:
            _required_text(self.request_id, "request_id")
            if len(self.request_id) > 128:
                raise RealtimeContractError("request_id exceeds 128 characters")
