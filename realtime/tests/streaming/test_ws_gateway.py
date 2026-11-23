from __future__ import annotations

from fastapi.testclient import TestClient

from realtime.poller_owner.runtime_mode import RuntimeMode
from realtime.streaming import (
    FeedKind,
    RawInput,
    RealtimeService,
    SourceCapability,
    SourceCatalog,
    StreamKind,
    SubscriptionRequest,
)
from realtime.ws_gateway import create_app
from realtime.ws_gateway.app import (
    _stage7_send_delay_seconds,
    _stage7_subscription_capacity,
)
from realtime.consumer import decode_raw_binary_frame


def service(
    *, retention_capacity: int = 4_096, subscription_capacity: int = 1_024
) -> RealtimeService:
    return RealtimeService(
        catalog=SourceCatalog(
            (
                SourceCapability(
                    source_id="qmt",
                    enabled=True,
                    feeds=frozenset({FeedKind.L1_TICK, FeedKind.L2_QUOTE}),
                    max_depth=10,
                ),
                SourceCapability(
                    source_id="emt",
                    enabled=True,
                    feeds=frozenset({FeedKind.L2_QUOTE}),
                    max_depth=5,
                ),
            )
        ),
        subscription_capacity=subscription_capacity,
        retention_capacity=retention_capacity,
    )


def test_stage7_slow_consumer_delay_is_replay_loopback_only() -> None:
    assert _stage7_send_delay_seconds(
        runtime_mode=RuntimeMode.REPLAY,
        client_host="127.0.0.1",
        header_value="250",
    ) == 0.25
    assert _stage7_send_delay_seconds(
        runtime_mode=RuntimeMode.REPLAY,
        client_host="127.0.0.1",
        header_value="1000",
    ) == 1.0
    assert _stage7_send_delay_seconds(
        runtime_mode=RuntimeMode.PRODUCTION,
        client_host="127.0.0.1",
        header_value="250",
    ) == 0.0
    assert _stage7_send_delay_seconds(
        runtime_mode=RuntimeMode.REPLAY,
        client_host="10.0.0.8",
        header_value="250",
    ) == 0.0
    assert _stage7_send_delay_seconds(
        runtime_mode=RuntimeMode.REPLAY,
        client_host="::1",
        header_value="1001",
    ) == 0.0


def test_health_endpoint_exposes_only_fixed_blue_green_identity() -> None:
    app = create_app(
        service(),
        runtime_mode=RuntimeMode.REPLAY,
        metrics_provider=lambda: "metric 1\n",
        health_metadata={
            "deployment_color": "green",
            "release_commit": "a" * 40,
            "replica": "r1",
        },
    )
    response = TestClient(app).get("/healthz")
    assert response.status_code == 200
    assert response.json() == {
        "status": "ready",
        "deployment_color": "green",
        "release_commit": "a" * 40,
        "replica": "r1",
    }


def test_l2_fit_route_is_removed_in_favor_of_l2_book() -> None:
    paths = {route.path for route in create_app(service()).routes}
    assert "/ws/l2-book" in paths
    assert "/ws/l2-fit" not in paths


def test_consumer_resync_total_survives_disconnect() -> None:
    realtime = service(subscription_capacity=1)
    subscription = realtime.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.RAW,
            symbols=("688525.SH",),
            feeds=(FeedKind.L2_QUOTE,),
        )
    )
    realtime.publish_raw(make_raw("qmt", sequence=1))
    realtime.publish_raw(make_raw("qmt", sequence=2))
    assert realtime.hub.snapshot()["consumer_resync_required"] == 1
    assert realtime.hub.snapshot()["consumer_resync_total"] == 1

    realtime.hub.unsubscribe(subscription.subscription_id)
    assert realtime.hub.snapshot()["consumer_resync_required"] == 0
    assert realtime.hub.snapshot()["consumer_resync_total"] == 1


def test_stage7_slow_consumer_capacity_is_replay_hook_only() -> None:
    assert _stage7_subscription_capacity(current=1_024, send_delay=1.0) == 32
    assert _stage7_subscription_capacity(current=16, send_delay=1.0) == 16
    assert _stage7_subscription_capacity(current=1_024, send_delay=0.0) == 1_024


def make_raw(
    source_id: str,
    *,
    sequence: int = 1,
    generation: int = 1,
    session_id: str | None = None,
) -> RawInput:
    return RawInput(
        source_id=source_id,
        source_session_id=session_id or f"{source_id}-session",
        source_generation=generation,
        source_sequence=sequence,
        feed_sequence=sequence,
        feed_kind=FeedKind.L2_QUOTE,
        symbol="688525.SH",
        exchange="SH",
        received_at_utc_ns=sequence,
        payload_encoding=f"{source_id}-json-lossless",
        raw_payload=b"payload",
        source_sdk_release="fixture",
        source_field_schema_revision="fixture",
    )


def test_raw_ws_uses_fixed_path_and_source_selected_in_subscribe_message() -> None:
    realtime = service()
    client = TestClient(create_app(realtime))
    with client.websocket_connect("/ws/raw") as websocket:
        websocket.send_json(
            {
                "op": "subscribe",
                "request_id": "r1",
                "source_id": "emt",
                "stream": "raw",
                "symbols": ["688525.SH"],
                "feeds": ["l2_quote"],
            }
        )
        subscribed = websocket.receive_json()
        assert subscribed["event_type"] == "control.subscribed"
        realtime.publish_raw(make_raw("qmt"))
        realtime.publish_raw(make_raw("emt"))
        event = websocket.receive_json()
        assert event["event_type"] == "raw.frame"
        assert event["source_id"] == "emt"
        assert event["stream"] == "raw"
        assert event["subscription_id"] == subscribed["subscription_id"]
        websocket.send_json({"op": "unsubscribe"})
        assert websocket.receive_json()["event_type"] == "control.subscription_ended"


def test_raw_ws_binary_encoding_preserves_exact_payload_and_echoes_request() -> None:
    realtime = service()
    client = TestClient(create_app(realtime))
    expected = b"\x00\xffexact-provider-payload"
    with client.websocket_connect("/ws/raw") as websocket:
        websocket.send_json(
            {
                "op": "subscribe",
                "request_id": "binary-consumer",
                "source_id": "qmt",
                "stream": "raw",
                "symbols": ["688525.SH"],
                "feeds": ["l2_quote"],
                "encoding": "binary",
            }
        )
        subscribed = websocket.receive_json()
        assert subscribed["payload"]["encoding"] == "binary"
        assert subscribed["payload"]["request_id"] == "binary-consumer"
        realtime.publish_raw(
            RawInput(
                source_id="qmt",
                source_session_id="qmt-session",
                source_generation=1,
                source_sequence=1,
                feed_sequence=1,
                feed_kind=FeedKind.L2_QUOTE,
                symbol="688525.SH",
                exchange="SH",
                received_at_utc_ns=1,
                payload_encoding="qmt-json-lossless",
                raw_payload=expected,
                source_sdk_release="fixture",
                source_field_schema_revision="fixture",
            )
        )
        decoded = decode_raw_binary_frame(websocket.receive_bytes())
        assert decoded.raw_payload == expected
        assert decoded.envelope["subscription_id"] == subscribed["subscription_id"]
        assert "raw_payload_base64" not in decoded.envelope["payload"]


def test_only_raw_subscription_accepts_encoding_and_request_id_is_bounded() -> None:
    client = TestClient(create_app(service()))
    with client.websocket_connect("/ws/l2-book") as websocket:
        websocket.send_json(
            {
                "op": "subscribe",
                "source_id": "qmt",
                "stream": "l2-book",
                "symbols": ["688525.SH"],
                "depth": 10,
                "encoding": "json",
            }
        )
        assert websocket.receive_json()["event_type"] == "control.rejected"
    with client.websocket_connect("/ws/raw") as websocket:
        request = {
            "op": "subscribe",
            "request_id": "x" * 129,
            "source_id": "qmt",
            "stream": "raw",
            "symbols": ["688525.SH"],
            "feeds": ["l2_quote"],
        }
        websocket.send_json(request)
        rejected = websocket.receive_json()
        assert rejected["payload"]["reason"] == "request_id must be 1..128 characters"


def test_ws_rejects_stream_that_does_not_match_fixed_path() -> None:
    client = TestClient(create_app(service()))
    with client.websocket_connect("/ws/raw") as websocket:
        websocket.send_json(
            {
                "op": "subscribe",
                "source_id": "qmt",
                "stream": "bars",
                "symbols": ["688525.SH"],
                "feeds": ["l2_quote"],
            }
        )
        rejected = websocket.receive_json()
        assert rejected["event_type"] == "control.rejected"


def test_raw_ws_rejects_hot_resume_and_directs_history_to_cold_api() -> None:
    client = TestClient(create_app(service()))
    with client.websocket_connect("/ws/raw") as websocket:
        websocket.send_json(
            {
                "op": "subscribe",
                "source_id": "qmt",
                "stream": "raw",
                "symbols": ["688525.SH"],
                "feeds": ["l2_quote"],
                "resume_from": "old-event",
            }
        )
        rejected = websocket.receive_json()
        assert rejected["event_type"] == "control.rejected"
        assert "cold query API" in rejected["payload"]["reason"]
