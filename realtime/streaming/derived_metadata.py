"""Opt-in derived-input numeric contract. Never rewrite provider/raw payloads.

An operator must approve the exact SDK/schema/instrument profile before calling
this adapter. No vendor units or ticks are inferred from captured values. The
runtime default remains unchanged; enabling a different profile requires a new
checkpoint namespace for both live and cold derived workers.
"""
from dataclasses import dataclass, replace
from decimal import Decimal, InvalidOperation, ROUND_HALF_EVEN
from hashlib import sha256
import json
import math

from realtime.streaming.contracts import FeedKind, PriceLevel, RawInput, RealtimeContractError


class DerivedMetadataError(RealtimeContractError):
    """The derived numeric contract cannot safely interpret this input."""


def _decimal(value, *, positive=False):
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise DerivedMetadataError("invalid numeric metadata/input") from None
    if not number.is_finite() or number < 0 or (positive and number == 0):
        raise DerivedMetadataError("non-finite or invalid numeric metadata/input")
    return number


@dataclass(frozen=True)
class DerivedNumericProfile:
    source_id: str
    symbol: str
    exchange: str
    sdk_release: str
    field_schema_revision: str
    revision: str
    price_tick: str
    quote_quantity_scale: str
    order_quantity_scale: str
    transaction_quantity_scale: str
    l1_quantity_scale: str
    amount_scale: str
    quantity_unit: str
    amount_unit: str
    # A tiny representation-error allowance, never a business rounding rule.
    price_tolerance_ticks: str = "0.00000001"

    def __post_init__(self):
        for name, value in vars(self).items():
            if not isinstance(value, str) or not value.strip():
                raise DerivedMetadataError(f"{name} must be explicit text")
        for name in ("price_tick", "quote_quantity_scale", "order_quantity_scale",
                     "transaction_quantity_scale", "l1_quantity_scale", "amount_scale"):
            _decimal(getattr(self, name), positive=True)
        if _decimal(self.price_tolerance_ticks) > Decimal("0.000001"):
            raise DerivedMetadataError("price tolerance cannot hide off-tick prices")

    @property
    def fingerprint(self):
        return sha256(json.dumps(vars(self), sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    def _float(self, value):
        result = float(value)
        if not math.isfinite(result) or (value > 0 and result == 0):
            raise DerivedMetadataError("derived number is outside float representation")
        return result

    def price(self, value):
        number = _decimal(value, positive=True)
        tick = Decimal(self.price_tick)
        ticks = (number / tick).to_integral_value(rounding=ROUND_HALF_EVEN)
        normalized = ticks * tick
        if normalized <= 0 or abs(number - normalized) > tick * Decimal(self.price_tolerance_ticks):
            raise DerivedMetadataError("price_off_tick")
        return self._float(normalized)

    def normalize(self, raw: RawInput) -> RawInput:
        """Return a marked derived copy; reject accidental repeated conversion."""
        expected = (self.source_id, self.symbol, self.exchange, self.sdk_release, self.field_schema_revision)
        actual = (raw.source_id, raw.symbol, raw.exchange, raw.source_sdk_release,
                  raw.source_field_schema_revision)
        if actual != expected:
            raise DerivedMetadataError("numeric_profile_identity_mismatch")
        if "derived_numeric_profile" in raw.metadata:
            raise DerivedMetadataError("numeric_input_already_marked")
        # A marker never approves a profile or silently skips conversion. The
        # original RawInput remains intact and is the only raw-publish input.
        scale = Decimal({FeedKind.L1_TICK: self.l1_quantity_scale,
                         FeedKind.L2_QUOTE: self.quote_quantity_scale,
                         FeedKind.L2_ORDER: self.order_quantity_scale,
                         FeedKind.L2_TRANSACTION: self.transaction_quantity_scale}[raw.feed_kind])

        def quantity(value):
            return self._float(_decimal(value) * scale)

        def levels(items):
            return tuple(PriceLevel(self.price(item.price), quantity(item.quantity)) for item in items)

        def book(value):
            if value is None:
                return None
            return replace(value, bids=levels(value.bids), asks=levels(value.asks),
                           price=None if value.price is None else self.price(value.price),
                           quantity=None if value.quantity is None else quantity(value.quantity))

        trade = raw.trade
        if trade is not None:
            trade = replace(trade, price=self.price(trade.price), quantity=quantity(trade.quantity),
                            amount=None if trade.amount is None else
                            self._float(_decimal(trade.amount) * Decimal(self.amount_scale)))
        return replace(raw, l2_update=book(raw.l2_update), l2_book_event=book(raw.l2_book_event), trade=trade,
                       metadata={**raw.metadata, "derived_numeric_profile": self.fingerprint,
                                 "derived_quantity_unit": self.quantity_unit,
                                 "derived_amount_unit": self.amount_unit})
