from __future__ import annotations

import json
import base64
from pathlib import Path

from fastapi.testclient import TestClient

from realtime.legacy_compat import LegacyCompatibilityConfig, create_legacy_candidate_app
from realtime.legacy_compat.app import HTTP_ROUTES, _current_l2
from realtime.legacy_compat.projector import raw_batch
from realtime.legacy_compat.differential import compare_routes, frame_differences
from realtime.streaming import (
    FeedKind,
    L2Update,
    PriceLevel,
    RawInput,
    RealtimeService,
    SourceCapability,
    SourceCatalog,
    StreamKind,
)


ROOT = Path(__file__).resolve().parents[3]


def _service() -> RealtimeService:
    return RealtimeService(
        catalog=SourceCatalog(
            (
                SourceCapability(
                    source_id="qmt",
                    enabled=True,
                    feeds=frozenset(
                        {FeedKind.L1_TICK, FeedKind.L2_QUOTE, FeedKind.L2_ORDER, FeedKind.L2_TRANSACTION}
                    ),
                    max_depth=10,
                ),
            )
        )
    )


def _routes(app) -> set[tuple[str, str]]:
    found: set[tuple[str, str]] = set()
    for route in app.routes:
        methods = getattr(route, "methods", None)
        if methods:
            found.update((method, route.path) for method in methods)
        elif getattr(route, "path", "").startswith("/ws/"):
            found.add(("WS", route.path))
    return found


def test_candidate_exposes_all_legacy_routes_and_new_routes() -> None:
    app = create_legacy_candidate_app(_service())
    routes = _routes(app)
    assert set(HTTP_ROUTES) <= routes
    inventory = json.loads(
        (ROOT / "contracts/realtime/legacy/legacy_contract_inventory.json").read_text(encoding="utf-8")
    )
    # The production-only read-only subscription query was added to the legacy
    # inventory after the original candidate app was frozen at 51 HTTP routes.
    assert len(HTTP_ROUTES) == 51
    assert len(inventory["http_routes"]) == 52
    candidate_inventory = dict(inventory)
    candidate_inventory["http_routes"] = [
        item for item in inventory["http_routes"]
        if item["path"] != "/api/v1/realtime/subscriptions"
    ]
    assert {("WS", item["path"]) for item in inventory["websocket_routes"]} <= routes
    assert {("WS", "/ws/raw"), ("WS", "/ws/l2-book"), ("WS", "/ws/bars")} <= routes
    difference = compare_routes(app, candidate_inventory)
    assert difference.compatible
    assert difference.missing_http == ()
    assert difference.missing_websocket == ()
    assert difference.added_websocket == ("/ws/bars", "/ws/l2-book", "/ws/raw")


def test_backend_must_be_loopback_and_cannot_recurse_to_public_port() -> None:
    for value in ("http://192.168.251.1:26011", "http://127.0.0.1:26001"):
        try:
            LegacyCompatibilityConfig(backend_http_url=value)
        except ValueError:
            pass
        else:
            raise AssertionError("unsafe legacy backend was accepted")


def test_quote_and_l2_quote_send_immediate_legacy_bootstrap() -> None:
    from time import time_ns
    realtime = _service()
    client = TestClient(create_legacy_candidate_app(realtime))
    realtime.publish_raw(
        RawInput(
            source_id="qmt", source_session_id="session", source_generation=1,
            source_sequence=1, feed_sequence=1, feed_kind=FeedKind.L2_QUOTE,
            symbol="688981.SH", exchange="SSE", received_at_utc_ns=1_789_349_460_000_000_000,
            payload_encoding="qmt-json-lossless", raw_payload=json.dumps({"vendor_payload": {
                "time": time_ns() // 1_000_000, "lastPrice": 10.0,
                "bidPrice": [9.99], "bidVol": [100], "askPrice": [10.01], "askVol": [120],
            }}).encode(), source_sdk_release="fixture",
            source_field_schema_revision="fixture",
            l2_update=L2Update(
                operation="snapshot", event_time_ns=1_789_349_460_000_000_000,
                bids=(PriceLevel(9.99, 100),), asks=(PriceLevel(10.01, 120),),
            ),
        )
    )
    with client.websocket_connect("/ws/quote?symbols=688981.SH") as websocket:
        quote = websocket.receive_json()
        assert quote["type"] == "quote_snapshot"
        assert quote["partial"] is False
        assert quote["data"]["688981.SH"]["selected_source"] == "L2"
        assert quote["data"]["688981.SH"]["bids"][0] == {"price": 9.99, "volume": 100.0}
    with client.websocket_connect("/ws/poller/l2/quote?symbols=688981.SH") as websocket:
        snapshot = websocket.receive_json()
        assert snapshot["contract_version"] == "qmt_l2_ws.v1"
        assert snapshot["type"] == "l2_snapshot"
        assert snapshot["strict_l2"] is True


def test_quote_bootstrap_uses_live_gateway_cache_without_cold_checkpoint() -> None:
    service = _service()
    payload = {
        "symbol": "688981.SH", "bids": [{"price": 9.99, "volume": 100}],
        "asks": [{"price": 10.01, "volume": 120}],
        "source_generation": 1, "source_sequence": 1,
    }
    service.hub.publish(
        source_id="qmt", stream=StreamKind.L2_BOOK, event_type="l2.book",
        payload=payload, published_at_utc_ns=123,
    )
    assert _current_l2(service, ("688981.SH",))["688981.SH"] == payload
    assert _current_l2(service, ("000001.SZ",)) == {}


def test_order_projection_preserves_fifo_record_batch() -> None:
    document = json.dumps(
        {"event_time_ns": 1_789_349_460_000_000_000, "vendor_payload": [{"price": 10.0}, {"price": 10.1}]},
        separators=(",", ":"),
    ).encode()
    import base64
    event = {
        "event_id": "evt-1",
        "payload": {
            "feed_kind": "l2_order", "symbol": "688981.SH", "source_session_id": "epoch",
            "source_sequence": 7, "feed_sequence": 3, "received_at_utc_ns": 99,
            "raw_payload_base64": base64.b64encode(document).decode(), "metadata": {},
        },
    }
    batch = raw_batch(event, period="l2order")
    assert batch is not None
    assert batch["type"] == "l2_order_batch"
    assert batch["record_count"] == 2
    assert batch["records"] == [{"price": 10.0}, {"price": 10.1}]


def _legacy_fixture(name: str) -> dict[str, object]:
    return json.loads(
        (ROOT / "contracts" / "realtime" / "legacy" / "fixtures" / name).read_text(
            encoding="utf-8"
        )
    )


def test_native_quote_frames_are_exactly_equal_to_sealed_legacy_fixtures(
    monkeypatch,
) -> None:
    from realtime.legacy_compat import projector

    now_ns = 1_789_349_460_000_000_000
    monkeypatch.setattr(projector, "time_ns", lambda: now_ns)
    fitted = {
        "688981.SH": {
            "symbol": "688981.SH",
            "quality_state": "READY",
            "received_at_utc_ns": now_ns,
            "depth": 10,
            "bids": [{"price": 9.99, "quantity": 100.0}],
            "asks": [{"price": 10.01, "quantity": 120.0}],
        }
    }
    quote = projector.quote_snapshot(fitted, partial=False)
    l2 = projector.l2_snapshot(fitted, partial=False)
    assert frame_differences(_legacy_fixture("ws_quote_snapshot.json"), quote) == ()
    assert frame_differences(_legacy_fixture("ws_l2_quote_snapshot.json"), l2) == ()


def test_native_fifo_frames_are_exactly_equal_to_sealed_legacy_fixtures(
    monkeypatch,
) -> None:
    from realtime.legacy_compat import projector

    now_ns = 1_789_349_460_000_000_200
    monkeypatch.setattr(projector, "time_ns", lambda: now_ns)
    cases = (
        (
            "l2order",
            "ws_l2_order_batch.json",
            "l2_order",
            1,
            "fixture-callback-1",
            "fixture-event-1",
            {"price": 10.0, "volume": 100, "order_type": 1},
        ),
        (
            "l2transaction",
            "ws_l2_transaction_batch.json",
            "l2_transaction",
            2,
            "fixture-callback-2",
            "fixture-event-2",
            {"price": 10.0, "volume": 100, "exec_type": 1},
        ),
    )
    for period, fixture, feed, source_sequence, callback_id, event_id, record in cases:
        vendor = {
            "event_time_ns": 1_789_349_460_000_000_000,
            "vendor_payload": record,
        }
        event = {
            "event_id": event_id,
            "payload": {
                "feed_kind": feed,
                "symbol": "688981.SH",
                "source_session_id": "fixture-epoch",
                "source_sequence": source_sequence,
                "feed_sequence": 1,
                "received_at_utc_ns": 1_789_349_460_000_000_100,
                "raw_payload_base64": base64.b64encode(
                    json.dumps(vendor, separators=(",", ":")).encode()
                ).decode(),
                "metadata": {
                    "callback_id": callback_id,
                    "qmt_callback_received_ts_ns": 1_789_349_460_000_000_000,
                    "server_received_ts_ns": 1_789_349_460_000_000_100,
                    "source_ts_first_ms": 1_789_349_460_000,
                    "source_ts_last_ms": 1_789_349_460_000,
                },
            },
        }
        actual = raw_batch(event, period=period)
        assert actual is not None
        assert frame_differences(_legacy_fixture(fixture), actual) == ()
