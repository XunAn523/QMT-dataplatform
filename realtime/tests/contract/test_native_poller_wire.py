"""Compare against executable OLD code, not the incomplete historical fixtures."""
import ast
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from realtime.legacy_compat import native_wire
from realtime.legacy_compat.app import LegacyCompatibilityConfig, create_legacy_candidate_app
from realtime.legacy_compat.native_hub import NativePollerHub
from realtime.streaming import FeedKind, RealtimeService, SourceCapability, SourceCatalog, StreamKind
from realtime.streaming.contracts import SubscriptionRequest

ROOT = Path(__file__).resolve().parents[2]
NOW = 1_790_660_000_000_000_000


def old_wire():
    source = (ROOT.parent / "quant/api/websocket.py").read_text(encoding="utf-8")
    names = {name for name in vars(native_wire) if name.startswith("_") and callable(getattr(native_wire, name))}
    nodes = [node for node in ast.parse(source).body if isinstance(node, ast.FunctionDef) and node.name in names]
    namespace = {"os": native_wire.os, "time": SimpleNamespace(time=lambda: NOW / 1e9, time_ns=lambda: NOW),
                 "coerce_epoch_ms": native_wire.coerce_epoch_ms,
                 "_STRICT_L2_SOURCE_POLICY": "l2_strict", "_POLLER_L2_WS_CONTRACT": "qmt_l2_ws.v1"}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "retained_legacy_wire", "exec"), namespace)
    return namespace


def record(price=10.0):
    return {"time": NOW // 1_000_000, "lastPrice": price, "volume": 12345,
            "amount": 67890.5, "bidPrice": [9.99-i*.01 for i in range(10)],
            "askPrice": [10.01+i*.01 for i in range(10)],
            "bidVol": list(range(100, 110)), "askVol": list(range(200, 210)),
            "vendorExtra": {"untouched": [1, "x", None]}}


def publish(hub, feed="l2_quote", seq=1, metadata=None, value=None):
    hub.publish(source_id="qmt", stream=StreamKind.RAW, event_type="raw.frame",
                payload={"symbol": "688008.SH", "feed_kind": feed, "source_session_id": "epoch",
                         "source_sequence": seq, "feed_sequence": seq,
                         "received_at_utc_ns": NOW, "metadata": metadata or {}},
                published_at_utc_ns=NOW,
                binary_payload=json.dumps({"vendor_payload": value if value is not None else record()}).encode())


def test_wire_functions_match_old_source_ast():
    old = ast.parse((ROOT.parent / "quant/api/websocket.py").read_text(encoding="utf-8"))
    new = ast.parse((ROOT / "legacy_compat/native_wire.py").read_text(encoding="utf-8"))
    originals = {n.name: ast.dump(n) for n in old.body if isinstance(n, ast.FunctionDef)}
    for node in new.body:
        if isinstance(node, ast.FunctionDef):
            assert ast.dump(node) == originals[node.name]


@pytest.mark.parametrize('query', ['', 'symbols=', 'symbols=,,,', 'symbols=%20',
    'symbols=688008.SH&symbols=000001.SZ', 'symbols=&symbols=688008.SH',
    'symbols=688008.SH,688008.SH,%20000001.SZ'])
def test_subscription_query_matches_old_implementation(query):
    from urllib.parse import parse_qs
    from realtime.legacy_compat.app import _symbols
    tree = ast.parse((ROOT.parent / 'quant/api/websocket.py').read_text(encoding='utf-8'))
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_requested_quote_symbols')
    namespace = {'WebSocket': object, 'parse_qs': parse_qs}
    exec(compile(ast.Module(body=[node], type_ignores=[]), 'old_query', 'exec'), namespace)
    ws = SimpleNamespace(url=SimpleNamespace(query=query))
    assert list(_symbols(ws)) == namespace['_requested_quote_symbols'](ws)


@pytest.mark.parametrize('path,kind', [('/ws/quote','quote_snapshot'),
    ('/ws/poller/l2/quote','l2_snapshot'),('/ws/poller/l2/order','subscribed'),
    ('/ws/poller/l2/transaction','subscribed')])
def test_explicit_empty_symbols_sends_empty_initial_and_heartbeat(path, kind):
    service = RealtimeService(catalog=SourceCatalog((SourceCapability(source_id='qmt', enabled=True,
        feeds=frozenset(FeedKind), max_depth=10),)), hub=NativePollerHub())
    app = create_legacy_candidate_app(service, native_only=True, config=LegacyCompatibilityConfig(heartbeat_seconds=.01))
    with TestClient(app).websocket_connect(path+'?symbols=,,,') as ws:
        initial = ws.receive_json()
        assert initial['type'] == kind
        assert initial.get('data', initial.get('symbols')) in ({}, [])
        assert ws.receive_json()['type'] == 'heartbeat'


@pytest.mark.parametrize("period", ["l2order", "l2transaction"])
def test_native_batches_differential_against_retained_old_code(monkeypatch, period):
    monkeypatch.setattr(native_wire, "time", SimpleNamespace(time=lambda: NOW / 1e9, time_ns=lambda: NOW))
    old = old_wire()
    # Unknown vendor fields, zeroes, nulls, large integers and multiple records
    # must survive with the same JSON types, not just match a field-name list.
    for count in (1, 2, 17):
        records = [{"price": 10.01, "volume": i, "time": NOW//1_000_000,
                    "orderNo": 2**53+i, "vendor": {"null": None, "flag": False}}
                   for i in range(count)]
        event = {"symbol": "688008.SH", "period": period, "records": records,
                 "event_id": "epoch:123:"+period+":688008.SH", "native_callback_seq": 123,
                 "period_callback_seq": 15, "symbol_period_seq": 7,
                 "received_at_ms": NOW//1_000_000, "source_ts_ms": NOW//1_000_000}
        expected = old["_poller_l2_batch_message"](event)
        actual = native_wire._poller_l2_batch_message(event)
        assert json.loads(json.dumps(actual)) == json.loads(json.dumps(expected))


@pytest.mark.parametrize("missing", [False, True])
def test_quote_full_fields_match_real_legacy_builders(monkeypatch, missing):
    monkeypatch.setattr(native_wire, "time", SimpleNamespace(time=lambda: NOW / 1e9, time_ns=lambda: NOW))
    hub = NativePollerHub()
    publish(hub, value=[record(), record(10.12)])
    event = None if missing else hub.current(("688008.SH",))["688008.SH"]["l2_quote"]
    old = old_wire()
    actual = native_wire._poller_l2_quote_entry("688008.SH", event)
    expected = old["_poller_l2_quote_entry"]("688008.SH", event)
    assert actual == expected
    for partial in (False, True):
        assert native_wire._poller_l2_quote_message({"688008.SH": actual}, event=event, partial=partial) == old["_poller_l2_quote_message"]({"688008.SH": expected}, event=event, partial=partial)
    if event:
        assert actual["orderbook"] == record(10.12)
        assert actual["records"] == [record(), record(10.12)]
        assert actual["last_price"] == 10.12


def test_callback_reassembly_sequences_and_missing_fragment_is_fail_closed():
    hub = NativePollerHub()
    sub = hub.subscribe(SubscriptionRequest(source_id="qmt", stream=StreamKind.RAW,
        symbols=("688008.SH",), feeds=(FeedKind.L2_ORDER,), encoding="binary"))
    metadata = {"native_callback_seq": 50, "period_callback_seq": 7, "symbol_period_seq": 3,
                "native_batch_record_count": 2, "native_batch_record_index": 0}
    publish(hub, "l2_order", metadata=metadata, value={"price": 1, "volume": 100})
    assert sub.try_next_message() is None
    publish(hub, "l2_order", seq=2, metadata={**metadata, "native_batch_record_index": 1}, value={"price": 2, "volume": 200})
    event = sub.try_next_message()["payload"]["event"]
    assert (event["native_callback_seq"], event["period_callback_seq"], event["symbol_period_seq"]) == (50, 7, 3)
    assert event["records"] == [{"price": 1, "volume": 100}, {"price": 2, "volume": 200}]
    assert event["source_ts_first_ms"] is None
    assert event["event_id"] == "epoch:50:l2order:688008.SH"
    publish(hub, "l2_order", seq=3, metadata={**metadata, "native_batch_record_index": 1})
    assert sub.try_next_message()["event_type"] == "legacy.degraded"


@pytest.mark.parametrize("period,feed", [("l2order", "l2_order"), ("l2transaction", "l2_transaction")])
def test_batch_matches_old_complete_format(monkeypatch, period, feed):
    monkeypatch.setattr(native_wire, "time", SimpleNamespace(time=lambda: NOW / 1e9, time_ns=lambda: NOW))
    hub = NativePollerHub()
    sub = hub.subscribe(SubscriptionRequest(source_id="qmt", stream=StreamKind.RAW,
        symbols=("688008.SH",), feeds=(FeedKind(feed),), encoding="binary"))
    publish(hub, feed, value=[record(), record(10.1)])
    event = sub.try_next_message()["payload"]["event"]
    assert native_wire._poller_l2_batch_message(event) == old_wire()["_poller_l2_batch_message"](event)


def service():
    return RealtimeService(catalog=SourceCatalog((SourceCapability(source_id="qmt", enabled=True,
        feeds=frozenset(FeedKind), max_depth=10),)), hub=NativePollerHub())


@pytest.mark.parametrize("path,period", [("/ws/quote", None), ("/ws/poller/l2/quote", "l2quote"),
    ("/ws/poller/l2/order", "l2order"), ("/ws/poller/l2/transaction", "l2transaction")])
def test_real_ws_bootstrap_and_heartbeat_contract(path, period):
    realtime = service()
    app = create_legacy_candidate_app(realtime, config=LegacyCompatibilityConfig(heartbeat_seconds=.01))
    publish(realtime.hub)
    with TestClient(app).websocket_connect(path+"?symbols=688008.SH") as ws:
        first = ws.receive_json()
        if period in {"l2order", "l2transaction"}:
            assert set(first) == {"contract_version", "type", "period", "source", "symbols", "history_replay", "server_ts", "server_ts_ns"}
            assert first["history_replay"] is False
        elif period == "l2quote":
            assert first["688008.SH"] == first["data"]["688008.SH"]
            assert first["data"]["688008.SH"]["records"] == [record()]
        else:
            selected = first["data"]["688008.SH"]
            assert selected["contract_version"] == "selected_quote.v1"
            assert "freshness_ttl_ms" in selected and "selection_seq" in selected
        beat = ws.receive_json()
        assert beat["type"] == "heartbeat"
        assert set(beat) == ({"type", "server_ts"} if period is None else
            {"contract_version", "type", "period", "source", "server_ts", "server_ts_ns"})


def test_slow_order_consumer_does_not_block_other_feeds_or_consumers():
    hub = NativePollerHub(subscription_capacity=2)
    request = lambda feed: SubscriptionRequest(source_id="qmt", stream=StreamKind.RAW,
        symbols=("688008.SH",), feeds=(FeedKind(feed),), encoding="binary")
    slow = hub.subscribe(request("l2_order"))
    fast = hub.subscribe(request("l2_order"))
    quote = hub.subscribe(request("l2_quote"))
    for seq in range(1, 101):
        publish(hub, "l2_order", seq=seq)
        assert fast.try_next_message()["event_type"] == "legacy.frame"
        publish(hub, seq=seq)
        assert quote.try_next_message()["event_type"] == "legacy.frame"
    assert slow.needs_resync
    assert not fast.needs_resync and not quote.needs_resync
