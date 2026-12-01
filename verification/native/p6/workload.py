"""Deterministic synthetic workloads. These records are never market evidence."""

from realtime.fit_archive.records import canonical
from realtime.split_runtime.protocol import timestamp
from realtime.split_runtime.l2_book_policy import L2BookPolicy
from realtime.standalone.native import policy_wire

DAY = "2026-11-10"
START = timestamp(DAY, 9, 30)


def symbols(count):
    return tuple(f"{600000 + i:06}.SH" for i in range(count))


def configuration(stocks):
    options = {} if len(stocks) <= 100 else {"scope_limit": len(stocks)}
    return dict(op="configure", schema="qmt.l2-replay.v1", allow_live=False, mode="lane",
                policy=policy_wire(L2BookPolicy.unverified(stocks, **options)),
                limits={"max_depth": 10, "max_symbols": len(stocks)},
                day=DAY, day_start_ns=timestamp(DAY, 0), book_epoch="p6-synthetic",
                quality_scope="GENERATION_ONLY_V1", accept_all=False)


def workload(stocks, rounds):
    for n in range(len(stocks) * rounds):
        symbol = stocks[n % len(stocks)]
        clock = START + (n + 1) * 100000
        generation, seq = 1, n // len(stocks) + 1
        levels = 10
        event = dict(event_time_ns=clock, kind="quote",
                     bids=[{"price": 1000 - i, "quantity": 100 + seq} for i in range(levels)],
                     asks=[{"price": 1001 + i, "quantity": 200 + seq} for i in range(levels)],
                     order_id=None, direction=None, order_type=None, price=None, quantity=None,
                     buy_order_id=None, sell_order_id=None, trade_flag=None, trade_type=None)
        data = {"source_id": "qmt", "source_session_id": "p6-fixture", "source_generation": generation,
                "source_sequence": n + 1, "feed_sequence": seq, "symbol": symbol, "exchange": "SSE",
                "received_at_utc_ns": clock + 1, "payload_encoding": "qmt-json-lossless",
                "source_sdk_release": "fixture", "source_field_schema_revision": "qmt-callback-envelope-v1",
                "feed_kind": "l2_quote", "event": event, "event_id": f"fixture-{n+1:06}",
                "payload_hash": f"{n+1:064x}", "legacy_update_time": None}
        yield dict(op="ingest", input=data, mapping="ok", now=clock + 1)


def split(stocks, requests, shards):
    partitions = [stocks[i::shards] for i in range(shards)]
    lookup = {symbol: index for index, items in enumerate(partitions) for symbol in items}
    buckets = [[] for _ in partitions]
    for req in requests:
        buckets[lookup[req["input"]["symbol"]]].append(req)
    return tuple(zip(partitions, buckets))


def normalize(result):
    return canonical({key: result[key] for key in ("result", "public", "error", "fitted")})
