"""Exact derived-Book normalization; raw input and raw WS stay untouched."""
from dataclasses import replace
from decimal import Decimal
import math
from realtime.compute import _extension

from realtime.streaming.contracts import PriceLevel

MAX_EXACT_SHARES = 2**53 - 1


class QuantityContractError(ValueError):
    pass


def _shares(value, scale):
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise QuantityContractError('finite nonnegative native quantity required')
    if type(value) is int or value.is_integer():
        result = int(value) * scale
    else:
        # 0.29 lots is exactly 29 shares, not float 28.999999999999996.
        exact = Decimal(str(value)) * scale
        if exact != exact.to_integral_value():
            raise QuantityContractError('fractional share cannot be rounded')
        result = int(exact)
    if not 0 <= result <= MAX_EXACT_SHARES:
        raise QuantityContractError('exact share quantity budget exceeded')
    return result


def normalize_event(event, policy):
    if policy.schema != 'l2-book-policy.v2':
        return event
    scale = policy.quantity_scale_for('l2_' + event.kind)
    if event.kind != 'quote':
        return replace(event, quantity=_shares(event.quantity, scale))
    if _extension is not None and len(event.bids)+len(event.asks)>=32:
        return replace(event,
            bids=_extension.normalize_quantity_levels(event.bids,scale,PriceLevel,_shares),
            asks=_extension.normalize_quantity_levels(event.asks,scale,PriceLevel,_shares))
    return replace(event,
        bids=tuple(PriceLevel(row.price, _shares(row.quantity, scale)) for row in event.bids),
        asks=tuple(PriceLevel(row.price, _shares(row.quantity, scale)) for row in event.asks))
