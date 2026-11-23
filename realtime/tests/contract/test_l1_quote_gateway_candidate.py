"""Opt-in quote contract; legacy mode and all three L2 routes remain isolated."""
import json
import time
from contextlib import ExitStack

from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect
import pytest

from realtime.legacy_compat.app import LegacyCompatibilityConfig, create_legacy_candidate_app
from realtime.legacy_compat.native_hub import NativePollerHub
from realtime.streaming import FeedKind, RealtimeService, SourceCapability, SourceCatalog, StreamKind

NOW = 1793168393551986000
SYMBOL = "600900.SH"


def publish(hub, feed, seq, price):
    record = {"time": 1793168390000 + seq, "lastPrice": price,
              "bidPrice": [price], "bidVol": [100], "askPrice": [price + 1], "askVol": [200]}
    hub.publish(source_id="qmt", stream=StreamKind.RAW, event_type="raw.frame",
                payload={"symbol": SYMBOL, "feed_kind": feed, "source_session_id": "epoch",
                         "source_sequence": seq, "feed_sequence": seq,
                         "received_at_utc_ns": NOW + seq, "metadata": {}},
                published_at_utc_ns=NOW + seq,
                binary_payload=json.dumps({"vendor_payload": record}).encode())


def service(hub):
    return RealtimeService(catalog=SourceCatalog((SourceCapability(source_id="qmt", enabled=True,
        feeds=frozenset(FeedKind), max_depth=10),)), hub=hub)


def test_opt_in_quote_is_l1_only_with_truthful_receipt_and_null_freshness():
    hub = NativePollerHub(l1_only_quote=True)
    publish(hub, "l1_tick", 1, 10)
    publish(hub, "l2_quote", 2, 99)
    app = create_legacy_candidate_app(service(hub), config=LegacyCompatibilityConfig(heartbeat_seconds=.01))
    with TestClient(app).websocket_connect("/ws/quote?symbols=" + SYMBOL) as ws:
        quote = ws.receive_json()["data"][SYMBOL]
        assert quote["selected_source"] == "L1" and quote["last_price"] == 10
        assert quote["sdk_callback_received_ts_ns"] == str(NOW + 1)
        assert quote["stale"] is None and quote["price_fresh"] is None


def test_l2_quote_bootstrap_retains_vendor_record_in_candidate_mode():
    hub = NativePollerHub(l1_only_quote=True)
    publish(hub, "l1_tick", 1, 10)
    publish(hub, "l2_quote", 2, 99)
    app = create_legacy_candidate_app(service(hub), config=LegacyCompatibilityConfig(heartbeat_seconds=.01))
    with TestClient(app).websocket_connect("/ws/poller/l2/quote?symbols=" + SYMBOL) as ws:
        quote = ws.receive_json()["data"][SYMBOL]
        assert quote["records"][-1]["lastPrice"] == 99


def test_missing_l1_is_unavailable_not_a_synthetic_l2_fallback():
    hub = NativePollerHub(l1_only_quote=True)
    publish(hub, "l2_quote", 1, 99)
    app = create_legacy_candidate_app(service(hub), config=LegacyCompatibilityConfig(heartbeat_seconds=.01))
    with TestClient(app).websocket_connect("/ws/quote?symbols=" + SYMBOL) as ws:
        quote = ws.receive_json()["data"][SYMBOL]
        assert quote["selected_source"] is None and quote["last_price"] is None
        assert quote["stale"] is None


def test_l2_failure_does_not_invalidate_a_cached_l1_quote():
    hub = NativePollerHub(l1_only_quote=True)
    publish(hub, "l1_tick", 1, 10)
    publish(hub, "l2_quote", 2, 99)
    hub.publish(source_id="qmt", stream=StreamKind.RAW, event_type="raw.gap",
                payload={"symbol": SYMBOL, "feed_kind": "l2_quote"},
                published_at_utc_ns=NOW + 3)
    assert hub.current((SYMBOL,))[SYMBOL]["selected"]["last_price"] == 10


def test_l1_failure_keeps_last_known_quote_without_l2_fallback():
    hub = NativePollerHub(l1_only_quote=True)
    publish(hub, "l1_tick", 1, 10)
    publish(hub, "l2_quote", 2, 99)
    hub.publish(source_id="qmt", stream=StreamKind.RAW, event_type="raw.gap",
                payload={"symbol": SYMBOL, "feed_kind": "l1_tick"},
                published_at_utc_ns=NOW + 3)
    assert hub.current((SYMBOL,))[SYMBOL]["selected"]["last_price"] == 10


def test_candidate_slow_receiver_eventually_gets_latest_without_fifo_resync():
    hub = NativePollerHub(l1_only_quote=True, subscription_capacity=2)
    publish(hub, "l1_tick", 1, 10)
    app = create_legacy_candidate_app(service(hub), config=LegacyCompatibilityConfig(heartbeat_seconds=.01))
    with TestClient(app).websocket_connect("/ws/quote?symbols=" + SYMBOL) as ws:
        assert ws.receive_json()["data"][SYMBOL]["last_price"] == 10
        for seq in range(2, 102):
            publish(hub, "l1_tick", seq, seq)
        messages = [ws.receive_json() for _ in range(12)]
        assert not any(item.get("type") == "transport_degraded" for item in messages)
        assert any(item.get("data", {}).get(SYMBOL, {}).get("last_price") == 101 for item in messages)


def test_candidate_connection_cap_is_released_on_disconnect():
    hub = NativePollerHub(l1_only_quote=True, max_l1_connections=2)
    app = create_legacy_candidate_app(service(hub), config=LegacyCompatibilityConfig(heartbeat_seconds=.01))
    with TestClient(app) as client, ExitStack() as stack:
        one = stack.enter_context(client.websocket_connect('/ws/quote?symbols=' + SYMBOL))
        two = stack.enter_context(client.websocket_connect('/ws/quote?symbols=' + SYMBOL))
        one.receive_json(); two.receive_json()
        assert hub.snapshot()['active_ws_connections'] == 2
        excess = stack.enter_context(client.websocket_connect('/ws/quote?symbols=' + SYMBOL))
        with pytest.raises(WebSocketDisconnect) as error:
            excess.receive_json()
        assert error.value.code == 1013
        one.close()
        deadline = time.monotonic() + 1
        while hub.snapshot()['active_ws_connections'] != 1 and time.monotonic() < deadline:
            time.sleep(.01)
        assert hub.snapshot()['active_ws_connections'] == 1
        replacement = stack.enter_context(client.websocket_connect('/ws/quote?symbols=' + SYMBOL))
        assert replacement.receive_json()['type'] == 'quote_snapshot'


def test_fifty_candidate_websockets_share_a_single_quote_cache():
    hub = NativePollerHub(l1_only_quote=True)
    publish(hub, 'l1_tick', 1, 10)
    app = create_legacy_candidate_app(service(hub), config=LegacyCompatibilityConfig(heartbeat_seconds=1))
    with TestClient(app) as client, ExitStack() as stack:
        clients = [stack.enter_context(client.websocket_connect('/ws/quote?symbols=' + SYMBOL)) for _ in range(50)]
        assert all(ws.receive_json()['data'][SYMBOL]['last_price'] == 10 for ws in clients)
        assert hub.snapshot()['active_ws_connections'] == 50
        over = stack.enter_context(client.websocket_connect('/ws/quote?symbols=' + SYMBOL))
        with pytest.raises(WebSocketDisconnect) as error:
            over.receive_json()
        assert error.value.code == 1013
        publish(hub, 'l1_tick', 2, 11)
        assert all(ws.receive_json()['data'][SYMBOL]['last_price'] == 11 for ws in clients)


def test_disconnect_during_cache_contention_releases_connection_slot():
    hub = NativePollerHub(l1_only_quote=True, max_l1_connections=1)
    app = create_legacy_candidate_app(service(hub), config=LegacyCompatibilityConfig(heartbeat_seconds=.01))
    hub._cache_lock.acquire()
    try:
        with TestClient(app) as client:
            with client.websocket_connect('/ws/quote?symbols=' + SYMBOL) as ws:
                ws.close()
                deadline = time.monotonic() + 1
                while hub.snapshot()['active_ws_connections'] and time.monotonic() < deadline:
                    time.sleep(.01)
                assert hub.snapshot()['active_ws_connections'] == 0
    finally:
        hub._cache_lock.release()
