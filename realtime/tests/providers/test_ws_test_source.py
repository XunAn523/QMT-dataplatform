from __future__ import annotations

import base64
import json

import pytest
from fastapi.testclient import TestClient

from realtime.benchmarks import run_ws_fit_latency
from realtime.providers import (
    BoundSourceAdapter,
    QmtCallbackAdapter,
    SourceSdkClient,
    WsTestSourceRegistry,
)
from realtime.poller_owner.runtime_mode import RuntimeMode, RuntimeModeViolation
from realtime.streaming import FeedKind, RealtimeService, SourceCapability, SourceCatalog
from realtime.ws_gateway import create_app


def _test_app():
    service = RealtimeService(
        catalog=SourceCatalog(
            (
                SourceCapability(
                    source_id="qmt",
                    enabled=True,
                    feeds=frozenset({FeedKind.L2_QUOTE}),
                    max_depth=10,
                ),
            )
        )
    )
    adapter = QmtCallbackAdapter(bridge=BoundSourceAdapter("qmt", service))
    session = adapter.activate_session(
        source_session_id="ws-test-session",
        source_generation=9,
        source_sdk_release="ws-test-source",
        source_field_schema_revision="fixture-fields",
        activation_reason="sdk_connect",
    )
    registry = WsTestSourceRegistry(
        adapters={"qmt": adapter},
        authorization_token="fixture-token",
        max_payload_bytes=1_024,
    )
    return (
        service,
        session,
        registry,
        create_app(
            service,
            test_source_registry=registry,
            runtime_mode=RuntimeMode.REPLAY,
        ),
    )


def _subscribe(websocket, stream: str) -> None:
    message = {
        "op": "subscribe",
        "source_id": "qmt",
        "stream": stream,
        "symbols": ["688525.SH"],
    }
    if stream == "raw":
        message["feeds"] = ["l2_quote"]
    else:
        message["depth"] = 10
    websocket.send_json(message)
    assert websocket.receive_json()["event_type"] == "control.subscribed"


def _snapshot_message(session_id: str) -> dict[str, object]:
    payload = json.dumps(
        {
            "feed_kind": "l2_quote",
            "operation": "snapshot",
            "event_time_ns": 123,
            "bids": [{"price": 10.0, "quantity": 100.0}],
            "asks": [{"price": 10.1, "quantity": 200.0}],
            "vendor_field": "preserved",
        },
        separators=(",", ":"),
    ).encode("utf-8")
    return {
        "op": "callback",
        "source_session_id": session_id,
        "source_sequence": 1,
        "feed_sequence": 1,
        "feed_kind": "l2_quote",
        "symbol": "688525.SH",
        "exchange": "SH",
        "payload_encoding": "qmt-json-lossless",
        "raw_payload_base64": base64.b64encode(payload).decode("ascii"),
        "source_callback_type": "ws_fixture_snapshot",
    }


def test_internal_source_route_exists_only_when_explicitly_registered() -> None:
    service, _, _, test_app = _test_app()
    path = "/internal/test/ws-source/{source_id}"
    assert path in {route.path for route in test_app.routes}
    assert path not in {route.path for route in create_app(service).routes}


def test_internal_source_route_is_rejected_outside_replay_mode() -> None:
    service, _, registry, _ = _test_app()
    with pytest.raises(RuntimeModeViolation, match="test source WebSocket"):
        create_app(service, test_source_registry=registry)
    with pytest.raises(RuntimeModeViolation, match="test source WebSocket"):
        create_app(
            service,
            test_source_registry=registry,
            runtime_mode=RuntimeMode.PRODUCTION,
        )


def test_test_source_requires_separate_authorization_token() -> None:
    _, _, _, app = _test_app()
    with TestClient(app).websocket_connect("/internal/test/ws-source/qmt") as websocket:
        rejected = websocket.receive_json()
        assert rejected["event_type"] == "source.callback.rejected"
        assert rejected["payload"]["reason"] == "test source unauthorized"


def test_source_websocket_replaces_sdk_and_publishes_raw_without_parsing() -> None:
    _, session, _, app = _test_app()
    client = TestClient(app)
    with (
        client.websocket_connect("/ws/raw") as raw_ws,
        client.websocket_connect(
            "/internal/test/ws-source/qmt",
            headers={"x-test-source-token": "fixture-token"},
        ) as source_ws,
    ):
        _subscribe(raw_ws, "raw")
        ready = source_ws.receive_json()
        assert ready == {
            "event_type": "control.test_source_ready",
            "source_id": "qmt",
            "source_session_id": session.source_session_id,
            "source_generation": 9,
        }

        source_ws.send_json(_snapshot_message(session.source_session_id))
        accepted = source_ws.receive_json()
        raw = raw_ws.receive_json()

        assert accepted["event_type"] == "source.callback.accepted"
        assert accepted["normalization_status"] == "deferred"
        assert accepted["processing_latency_ns"] >= 0
        frozen_payload = base64.b64decode(raw["payload"]["raw_payload_base64"])
        assert json.loads(frozen_payload)["vendor_field"] == "preserved"
        assert raw["payload"]["source_generation"] == 9
        assert raw["payload"]["metadata"]["normalization_status"] == "deferred"


def test_source_websocket_accepts_bounded_atomic_callback_batch() -> None:
    _, session, _, app = _test_app()
    client = TestClient(app)
    with (
        client.websocket_connect("/ws/raw") as raw_ws,
        client.websocket_connect(
            "/internal/test/ws-source/qmt",
            headers={"x-test-source-token": "fixture-token"},
        ) as source_ws,
    ):
        _subscribe(raw_ws, "raw")
        source_ws.receive_json()
        first = _snapshot_message(session.source_session_id)
        second = _snapshot_message(session.source_session_id)
        second["source_sequence"] = 2
        second["feed_sequence"] = 2
        source_ws.send_json({"op": "callback_batch", "callbacks": [first, second]})
        accepted = source_ws.receive_json()
        raw = (raw_ws.receive_json(), raw_ws.receive_json())

    assert accepted["event_type"] == "source.callback_batch.accepted"
    assert accepted["callback_count"] == 2
    assert [item["payload"]["source_sequence"] for item in raw] == [1, 2]


def test_source_websocket_rejects_pre_normalized_derived_fields() -> None:
    _, session, _, app = _test_app()
    with TestClient(app).websocket_connect(
        "/internal/test/ws-source/qmt",
        headers={"x-test-source-token": "fixture-token"},
    ) as source_ws:
        source_ws.receive_json()
        message = _snapshot_message(session.source_session_id)
        message["l2_update"] = {"operation": "snapshot"}
        source_ws.send_json(message)
        rejected = source_ws.receive_json()
        assert rejected["event_type"] == "source.callback.rejected"
        assert "unsupported test source fields: l2_update" in rejected["payload"]["reason"]


def test_malformed_payload_is_accepted_raw_without_callback_parsing() -> None:
    _, session, _, app = _test_app()
    client = TestClient(app)
    with (
        client.websocket_connect("/ws/raw") as raw_ws,
        client.websocket_connect(
            "/internal/test/ws-source/qmt",
            headers={"x-test-source-token": "fixture-token"},
        ) as source_ws,
    ):
        _subscribe(raw_ws, "raw")
        source_ws.receive_json()
        message = _snapshot_message(session.source_session_id)
        malformed = b'{"operation":"snapshot","vendor_field":"still-preserved"}'
        message["raw_payload_base64"] = base64.b64encode(malformed).decode("ascii")
        source_ws.send_json(message)

        accepted = source_ws.receive_json()
        raw = raw_ws.receive_json()
        assert accepted["normalization_status"] == "deferred"
        assert accepted["normalization_error_code"] is None
        assert base64.b64decode(raw["payload"]["raw_payload_base64"]) == malformed
        assert raw["payload"]["metadata"]["normalization_status"] == "deferred"


def test_source_websocket_rejects_stale_session_without_echoing_raw_payload() -> None:
    _, _, _, app = _test_app()
    with TestClient(app).websocket_connect(
        "/internal/test/ws-source/qmt",
        headers={"x-test-source-token": "fixture-token"},
    ) as source_ws:
        source_ws.receive_json()
        message = _snapshot_message("old-session")
        source_ws.send_json(message)
        rejected = source_ws.receive_json()
        assert rejected["event_type"] == "source.callback.rejected"
        assert "inactive source session" in rejected["payload"]["reason"]
        assert message["raw_payload_base64"] not in str(rejected)


def test_ws_fit_latency_benchmark_reports_percentiles_and_integrity() -> None:
    report = run_ws_fit_latency(source_id="qmt", samples=10)
    assert report["source_id"] == "qmt"
    assert report["sdk_invoked"] is False
    assert report["integrity"] == {
        "accepted": 10,
        "l2_snapshots": 10,
        "sequence_errors": 0,
    }
    assert report["worker_mode"] == "background"
    for metric in ("source_accept_processing", "websocket_end_to_end"):
        summary = report[metric]
        assert summary["samples"] == 10
        assert 0 <= summary["p50_ns"] <= summary["p95_ns"] <= summary["p99_ns"]
        assert summary["p99_ns"] <= summary["max_ns"]

    with pytest.raises(ValueError, match="only qmt"):
        run_ws_fit_latency(source_id="emt", samples=1)


def test_real_sdk_call_surface_is_retained_without_importing_a_vendor_sdk() -> None:
    assert {"connect", "subscribe", "unsubscribe", "close"} <= {
        name for name in SourceSdkClient.__dict__ if not name.startswith("_")
    }
