"""Deterministic, lossless Python provider fixtures; no proprietary SDK needed."""
from dataclasses import replace
import json
from realtime.fit_archive.records import canonical
from realtime.streaming.contracts import FeedKind
from verification.native.p5.test_standalone import fact


def universe(count):
    half = count // 2
    return tuple(f"{600000+i:06d}.SH" for i in range(half)) + tuple(
        f"{i+1:06d}.SZ" for i in range(count-half))


def mixed(stocks, start):
    bids = [{"price": 1000-i, "quantity": 200+i} for i in range(10)]
    asks = [{"price": 1001+i, "quantity": 300+i} for i in range(10)]
    for phase, feed in enumerate((FeedKind.L2_QUOTE, FeedKind.L2_ORDER, FeedKind.L2_TRANSACTION), 1):
        for index, symbol in enumerate(stocks, 1):
            order = index + 1000
            props = (
                dict(bidPrice=[r["price"] for r in bids], bidVol=[r["quantity"] for r in bids],
                     askPrice=[r["price"] for r in asks], askVol=[r["quantity"] for r in asks]),
                dict(entrustNo=order, entrustDirection=1, entrustType=1, price=1000, volume=10),
                dict(buyNo=order, sellNo=order-1, tradeFlag=1, tradeType=0, price=1000, volume=5,
                     amount=5000),
            )[phase-1]
            raw = fact(start+(phase-1)*len(stocks)+index, feed, phase, count=1, symbol=symbol, **props)
            if phase == 1:
                value = json.loads(raw.raw_payload)
                value.update(operation="snapshot", bids=bids, asks=asks)
                raw = replace(raw, raw_payload=canonical(value))
            yield raw
