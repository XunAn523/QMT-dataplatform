from __future__ import annotations

import asyncio
import json

from fastapi.testclient import TestClient

from realtime.legacy_compat.fitted_socket import (
    FittedSocketConfig,
    _next_subscription_messages,
    create_fitted_socket_app,
)
from realtime.streaming import (
    FeedKind,
    L2Update,
    PriceLevel,
    RawInput,
    RealtimeService,
    SourceCapability,
    SourceCatalog,
)


def _service() -> RealtimeService:
    service = RealtimeService(
        catalog=SourceCatalog(
            (SourceCapability("qmt", True, frozenset(FeedKind), 10),)
        )
    )
    service.publish_raw(
        RawInput(
            source_id="qmt",
            source_session_id="session-1",
            source_generation=1,
            source_sequence=1,
            feed_sequence=1,
            feed_kind=FeedKind.L2_QUOTE,
            symbol="000001.SZ",
            exchange="SZ",
            received_at_utc_ns=1_000_000,
            payload_encoding="qmt-json-lossless",
            raw_payload=json.dumps(
                {
                    "feed_kind": "l2_quote",
                    "operation": "snapshot",
                    "event_time_ns": 1_000_000,
                    "bids": [{"price": 10.0, "quantity": 100.0}],
                    "asks": [{"price": 10.1, "quantity": 120.0}],
                }
            ).encode(),
            source_sdk_release="fixture",
            source_field_schema_revision="fixture-v1",
            l2_update=L2Update(
                operation="snapshot",
                event_time_ns=1_000_000,
                bids=(PriceLevel(10.0, 100.0),),
                asks=(PriceLevel(10.1, 120.0),),
            ),
        )
    )
    return service


def test_fitted_socket_preserves_hello_welcome_and_bootstrap_contract() -> None:
    app = create_fitted_socket_app(
        _service(),
        config=FittedSocketConfig(
            auth_token="secret", allowed_symbols=("000001.SZ",)
        ),
    )
    client = TestClient(app)
    assert client.get("/healthz").json()["ws_contract"] == "m1_l2_fitted_ws.v1"
    with client.websocket_connect("/ws/m1/l2/fitted-tick") as websocket:
        websocket.send_json(
            {
                "type": "HELLO",
                "contract_version": "m1_l2_fitted_ws.v1",
                "consumer_id": "old-client",
                "symbols": ["000001.SZ"],
                "mode": "delta",
                "encoding": "json",
                "resume_token": {},
                "auth_token": "secret",
            }
        )
        welcome = websocket.receive_json()
        bootstrap = websocket.receive_json()
    assert welcome["type"] == "WELCOME"
    assert welcome["contract_version"] == "m1_l2_fitted_ws.v1"
    assert bootstrap["type"] == "SNAPSHOT"
    assert bootstrap["snapshot"]["contract_version"] == "m1_l2_fitted_tick.v1"
    assert bootstrap["snapshot"]["book"]["bids"][0] == {
        "level": 1,
        "price": 10.0,
        "volume": 100.0,
    }


def test_fitted_socket_rejects_bad_auth_without_leaking_token() -> None:
    app = create_fitted_socket_app(
        _service(),
        config=FittedSocketConfig(
            auth_token="secret", allowed_symbols=("000001.SZ",)
        ),
    )
    with TestClient(app).websocket_connect("/ws/m1/l2/fitted-tick") as websocket:
        websocket.send_json(
            {
                "type": "HELLO",
                "contract_version": "m1_l2_fitted_ws.v1",
                "consumer_id": "old-client",
                "symbols": ["000001.SZ"],
                "auth_token": "wrong",
            }
        )
        error = websocket.receive_json()
    assert error == {
        "type": "ERROR",
        "reason": "unauthorized",
        "contract_version": "m1_l2_fitted_ws.v1",
    }


def test_fitted_socket_keeps_all_simultaneously_completed_lanes() -> None:
    class ImmediateSubscription:
        def __init__(self, sequence: int) -> None:
            self._sequence = sequence

        async def next_message_async(self, _timeout_seconds: float):
            return {"payload": {"source_sequence": self._sequence}}

    completed = asyncio.run(
        _next_subscription_messages(
            (
                (ImmediateSubscription(1), "l2quote"),
                (ImmediateSubscription(2), "l2order"),
                (ImmediateSubscription(3), "l2transaction"),
            ),
            timeout_seconds=1.0,
        )
    )

    assert {
        (str(message["payload"]["source_sequence"]), period)
        for message, period in completed
        if message is not None
    } == {
        ("1", "l2quote"),
        ("2", "l2order"),
        ("3", "l2transaction"),
    }
