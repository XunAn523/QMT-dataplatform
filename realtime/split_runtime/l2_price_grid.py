"""Integer price keys for an explicitly approved, per-symbol quote grid.

Only IEEE float encoding noise within four ULPs is accepted. No quantity
conversion and no market-wide tick-size assumption are performed.
"""
from dataclasses import replace
from decimal import Decimal,InvalidOperation
import math
from realtime.compute import _extension
from realtime.streaming.contracts import PriceLevel

class PriceGridError(ValueError):pass

class PriceGrid:
    def __init__(self,tick):
        try:d=Decimal(tick) if isinstance(tick,str) else None
        except InvalidOperation:raise PriceGridError('invalid tick') from None
        if d is None or not d.is_finite() or not Decimal('0.000000001')<=d<=1000000:
            raise PriceGridError('bounded explicit tick required')
        self.decimal=d;self.tick=float(d);self._cache={0:0.0}

    def key(self,price,*,allow_zero=False):
        if isinstance(price,bool) or not isinstance(price,(int,float)) or not math.isfinite(price):raise PriceGridError('finite price required')
        if price==0 and allow_zero:return 0
        if price<=0:raise PriceGridError('positive price required')
        ratio=price/self.tick
        if not math.isfinite(ratio) or ratio>2**53-1:raise PriceGridError('price key precision budget')
        key=round(ratio);canonical=key*self.tick
        tolerance=4*max(math.ulp(float(price)),math.ulp(canonical))
        if key<=0 or tolerance>=self.tick/4 or abs(price-canonical)>tolerance:
            raise PriceGridError('price outside approved grid')
        return key

    def price(self,key):
        if type(key) is not int or not 0<=key<2**53:raise PriceGridError('integer price key required')
        if key not in self._cache:
            if len(self._cache)>=4096:self._cache.clear()
            self._cache[key]=float(self.decimal*key)
        return self._cache[key]

    @property
    def cached_prices(self):return len(self._cache)


def encode_event(event,grid):
    if event.kind!='quote':return replace(event,price=grid.key(event.price,allow_zero=event.price==0))
    def levels(rows):
        if _extension is not None and type(rows) is tuple:
            try:
                encoded=_extension.encode_price_levels(rows,grid.tick,PriceLevel)
            except ValueError as exc:
                raise PriceGridError(str(exc)) from exc
            if encoded is not None:return encoded
        result=[];seen=set()
        for row in rows:
            key=grid.key(row.price)
            if key in seen:raise PriceGridError('duplicate normalized price')
            if isinstance(row.quantity,bool) or not isinstance(row.quantity,(int,float)) or not math.isfinite(row.quantity) or row.quantity<0:
                raise PriceGridError('invalid native quantity')
            seen.add(key);result.append(PriceLevel(key,row.quantity))
        return tuple(result)
    return replace(event,bids=levels(event.bids),asks=levels(event.asks))
