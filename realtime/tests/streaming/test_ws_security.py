from __future__ import annotations

from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect
import pytest

from realtime.poller_owner.runtime_mode import RuntimeMode, RuntimeModeViolation
from realtime.streaming import (
    FeedKind,
    RawInput,
    RealtimeService,
    SourceCapability,
    SourceCatalog,
    StreamKind,
)
from realtime.ws_gateway import (
    GatewayPrincipal,
    GatewaySecurityError,
    InMemoryGatewayAuditSink,
    PublicWsSecurityPolicy,
    TrustedIntranetIdentityProvider,
    create_app,
)


def service() -> RealtimeService:
    return RealtimeService(
        catalog=SourceCatalog(
            (
                SourceCapability(
                    "qmt",
                    True,
                    frozenset({FeedKind.L2_QUOTE}),
                    10,
                ),
            )
        )
    )


def policy(**overrides) -> PublicWsSecurityPolicy:
    values = {
        "bearer_token": "public-fixture-token",
        "tls_terminated": True,
        "allow_raw": True,
        "heartbeat_interval_seconds": 0.01,
    }
    values.update(overrides)
    return PublicWsSecurityPolicy(**values)


def raw(payload: bytes = b"payload") -> RawInput:
    return RawInput(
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
        raw_payload=payload,
        source_sdk_release="fixture",
        source_field_schema_revision="fixture",
    )


def raw_subscribe() -> dict[str, object]:
    return {
        "op": "subscribe",
        "source_id": "qmt",
        "stream": "raw",
        "symbols": ["688525.SH"],
        "feeds": ["l2_quote"],
    }


def test_production_gateway_requires_owner_guard_security_and_tls() -> None:
    with pytest.raises(RuntimeModeViolation, match="owner guard"):
        create_app(service(), runtime_mode=RuntimeMode.PRODUCTION)
    with pytest.raises(GatewaySecurityError, match="security policy"):
        create_app(
            service(),
            runtime_mode=RuntimeMode.PRODUCTION,
            owner_guard_passed=True,
        )
    with pytest.raises(GatewaySecurityError, match="TLS"):
        create_app(
            service(),
            runtime_mode=RuntimeMode.PRODUCTION,
            owner_guard_passed=True,
            security_policy=policy(tls_terminated=False),
        )


def test_public_gateway_rejects_missing_bearer_without_echoing_secret() -> None:
    app = create_app(service(), security_policy=policy())
    with TestClient(app).websocket_connect("/ws/raw") as websocket:
        rejected = websocket.receive_json()
        assert rejected["event_type"] == "control.rejected"
        assert rejected["payload"]["reason"] == "public WS unauthorized"
        assert "public-fixture-token" not in str(rejected)


def test_trusted_intranet_gateway_needs_no_consumer_credentials() -> None:
    trusted = PublicWsSecurityPolicy(
        tls_terminated=True,
        identity_provider=TrustedIntranetIdentityProvider(),
        allow_raw=True,
        max_connections=0,
        resume_secret=b"r" * 32,
    )
    app = create_app(service(), security_policy=trusted)
    with TestClient(app).websocket_connect("/ws/raw") as websocket:
        websocket.send_json(raw_subscribe())
        subscribed = websocket.receive_json()
        assert subscribed["event_type"] == "control.subscribed"


def test_zero_connection_capacity_has_no_policy_cap() -> None:
    from realtime.ws_gateway.security import ConnectionLimiter

    limiter = ConnectionLimiter(0)
    for _ in range(10_000):
        assert limiter.acquire()
    assert limiter.active == 10_000
    for _ in range(10_000):
        limiter.release()
    assert limiter.active == 0


def test_raw_access_and_subscription_symbol_quota_are_server_owned() -> None:
    denied_raw = create_app(service(), security_policy=policy(allow_raw=False))
    with TestClient(denied_raw).websocket_connect(
        "/ws/raw", headers={"authorization": "Bearer public-fixture-token"}
    ) as websocket:
        websocket.send_json(raw_subscribe())
        rejected = websocket.receive_json()
        assert rejected["event_type"] == "control.rejected"
        assert "raw payload access" in rejected["payload"]["reason"]

    quota_app = create_app(service(), security_policy=policy(max_symbols=1))
    with TestClient(quota_app).websocket_connect(
        "/ws/raw", headers={"authorization": "Bearer public-fixture-token"}
    ) as websocket:
        request = raw_subscribe()
        request["symbols"] = ["688525.SH", "600000.SH"]
        websocket.send_json(request)
        rejected = websocket.receive_json()
        assert rejected["event_type"] == "control.rejected"
        assert rejected["payload"]["reason"] == "subscription symbol quota exceeded"


def test_idle_public_connection_receives_heartbeat_and_safe_audit() -> None:
    audits = InMemoryGatewayAuditSink()
    app = create_app(service(), security_policy=policy(), audit_sink=audits)
    with TestClient(app).websocket_connect(
        "/ws/raw", headers={"authorization": "Bearer public-fixture-token"}
    ) as websocket:
        websocket.send_json(raw_subscribe())
        assert websocket.receive_json()["event_type"] == "control.subscribed"
        heartbeat = websocket.receive_json()
        assert heartbeat["event_type"] == "control.heartbeat"
        websocket.send_json({"op": "unsubscribe"})
        assert websocket.receive_json()["event_type"] == "control.subscription_ended"
    records = audits.records()
    assert {record.action for record in records} >= {"subscribe", "disconnect"}
    assert "public-fixture-token" not in str(records)


def test_output_message_byte_limit_resyncs_only_that_connection() -> None:
    realtime = service()
    app = create_app(
        realtime,
        security_policy=policy(max_message_bytes=400, max_bytes_per_second=10_000),
    )
    with TestClient(app).websocket_connect(
        "/ws/raw", headers={"authorization": "Bearer public-fixture-token"}
    ) as websocket:
        websocket.send_json(raw_subscribe())
        assert websocket.receive_json()["event_type"] == "control.subscribed"
        realtime.publish_raw(raw(b"x" * 1_024))
        resync = websocket.receive_json()
        assert resync["event_type"] == "control.resync_required"
        assert resync["payload"]["reason"] == "output_message_too_large"
        with pytest.raises(WebSocketDisconnect) as closed:
            websocket.receive_json()
        assert closed.value.code == 1013


def test_output_rate_quota_sends_resync_then_explicit_close() -> None:
    realtime = service()
    app = create_app(realtime, security_policy=policy(max_message_bytes=10000, max_bytes_per_second=100))
    with TestClient(app).websocket_connect('/ws/raw', headers={'authorization': 'Bearer public-fixture-token'}) as ws:
        ws.send_json(raw_subscribe())
        assert ws.receive_json()['event_type'] == 'control.subscribed'
        realtime.publish_raw(raw())
        assert ws.receive_json()['payload']['reason'] == 'output_rate_quota_exceeded'
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()
        assert closed.value.code == 1013


@pytest.mark.parametrize('terminal', [False, True])
def test_resync_closes_terminal_subscription_only(terminal):
    realtime = service()
    app = create_app(realtime, security_policy=policy())
    with TestClient(app).websocket_connect('/ws/raw', headers={'authorization': 'Bearer public-fixture-token'}) as ws:
        ws.send_json(raw_subscribe())
        assert ws.receive_json()['event_type'] == 'control.subscribed'
        subscription = realtime.hub._subscription_snapshot[0]
        subscription.require_resync(reason='test_gap', published_at_utc_ns=1, terminal=terminal)
        assert ws.receive_json()['event_type'] == 'control.resync_required'
        if terminal:
            with pytest.raises(WebSocketDisconnect) as closed:
                ws.receive_json()
            assert closed.value.code == 1013
        else:
            realtime.publish_raw(raw())
            message = ws.receive_json()
            while message['event_type'] == 'control.heartbeat':
                message = ws.receive_json()
            assert message['event_type'] == 'raw.frame'


def test_resume_token_is_bound_to_principal_source_stream_and_generation() -> None:
    principal = GatewayPrincipal(
        principal_id="strategy-a",
        allowed_sources=frozenset({"qmt"}),
        allowed_streams=frozenset({StreamKind.L2_BOOK}),
    )
    secured = policy(resume_secret=b"r" * 32)
    token = secured.issue_resume_token(
        principal=principal,
        source_id="qmt",
        stream=StreamKind.L2_BOOK,
        event_id="l2-event",
        source_generation=7,
    )
    assert secured.verify_resume_token(
        token,
        principal=principal,
        source_id="qmt",
        stream=StreamKind.L2_BOOK,
    ) == "l2-event"
    other = GatewayPrincipal(
        principal_id="strategy-b",
        allowed_sources=frozenset({"qmt"}),
        allowed_streams=frozenset({StreamKind.L2_BOOK}),
    )
    with pytest.raises(GatewaySecurityError, match="identity"):
        secured.verify_resume_token(
            token,
            principal=other,
            source_id="qmt",
            stream=StreamKind.L2_BOOK,
        )
