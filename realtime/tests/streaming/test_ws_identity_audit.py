from __future__ import annotations

import base64
import hashlib
import hmac
import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from realtime.streaming import (
    FeedKind,
    RealtimeService,
    SourceCapability,
    SourceCatalog,
    StreamKind,
    SubscriptionRequest,
)
from realtime.ws_gateway import create_app
from realtime.ws_gateway.audit import JsonlGatewayAuditSink
from realtime.ws_gateway.security import (
    GatewayAuditRecord,
    GatewaySecurityError,
    HmacJwtIdentityProvider,
    PublicWsSecurityPolicy,
)


SECRET = b"test-only-32-byte-minimum-jwt-key-material"


def token(claims: dict[str, object], *, secret: bytes = SECRET) -> str:
    header = _encode({"alg": "HS256", "typ": "JWT"})
    payload = _encode(claims)
    signed = f"{header}.{payload}".encode()
    signature = base64.urlsafe_b64encode(
        hmac.new(secret, signed, hashlib.sha256).digest()
    ).rstrip(b"=").decode()
    return f"{header}.{payload}.{signature}"


def claims(**overrides: object) -> dict[str, object]:
    value: dict[str, object] = {
        "iss": "identity.example",
        "aud": "realtime-ws",
        "sub": "strategy-alpha",
        "exp": 2_000,
        "nbf": 900,
        "mtls_sub": "CN=strategy-alpha",
        "sources": ["qmt"],
        "streams": ["l2-book", "bars"],
        "symbols": ["600000.SH"],
        "max_depth": 10,
        "periods": ["1m"],
    }
    value.update(overrides)
    return value


def provider() -> HmacJwtIdentityProvider:
    return HmacJwtIdentityProvider(
        secret=SECRET,
        issuer="identity.example",
        audience="realtime-ws",
        clock=lambda: 1_000,
    )


def test_jwt_mtls_identity_is_signature_time_audience_and_subject_bound() -> None:
    valid = token(claims())
    principal = provider().authenticate(
        f"Bearer {valid}", "CN=strategy-alpha"
    )
    assert principal is not None
    assert principal.principal_id == "strategy-alpha"
    assert provider().authenticate(f"Bearer {valid}", "CN=other") is None
    assert provider().authenticate(
        f"Bearer {token(claims(), secret=b'x' * 32)}", "CN=strategy-alpha"
    ) is None
    assert provider().authenticate(
        f"Bearer {token(claims(exp=999))}", "CN=strategy-alpha"
    ) is None
    assert provider().authenticate(
        f"Bearer {token(claims(aud='other'))}", "CN=strategy-alpha"
    ) is None


def test_verified_principal_entitlements_are_enforced() -> None:
    policy = PublicWsSecurityPolicy(
        tls_terminated=True,
        identity_provider=provider(),
        allow_raw=True,
    )
    principal = policy.authenticate(
        f"Bearer {token(claims())}", "CN=strategy-alpha"
    )
    assert principal is not None
    policy.validate_request(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.L2_BOOK,
            symbols=("600000.SH",),
            depth=10,
        ),
        principal,
    )
    with pytest.raises(GatewaySecurityError, match="symbol"):
        policy.validate_request(
            SubscriptionRequest(
                source_id="qmt",
                stream=StreamKind.L2_BOOK,
                symbols=("600001.SH",),
                depth=10,
            ),
            principal,
        )
    with pytest.raises(GatewaySecurityError, match="stream"):
        policy.validate_request(
            SubscriptionRequest(
                source_id="qmt",
                stream=StreamKind.RAW,
                symbols=("600000.SH",),
                feeds=(FeedKind.L2_QUOTE,),
            ),
            principal,
        )


def test_gateway_audit_is_fsync_persistent_and_tamper_evident(tmp_path: Path) -> None:
    root = tmp_path / "audit"
    record = GatewayAuditRecord(
        action="subscribe",
        source_id="qmt",
        stream="l2-book",
        occurred_at_utc_ns=1,
        outcome="accepted",
        principal_id="strategy-alpha",
    )
    JsonlGatewayAuditSink(root).record(record)
    reopened = JsonlGatewayAuditSink(root)
    assert reopened.records() == (record,)
    path = root / "gateway-audit.jsonl"
    path.write_bytes(path.read_bytes().replace(b"accepted", b"rejected"))
    with pytest.raises(GatewaySecurityError, match="checksum"):
        JsonlGatewayAuditSink(root)


def test_gateway_uses_jwt_and_mtls_principal_for_subscription(tmp_path: Path) -> None:
    service = RealtimeService(
        catalog=SourceCatalog(
            (
                SourceCapability(
                    "qmt", True, frozenset({FeedKind.L2_QUOTE}), 10
                ),
            )
        )
    )
    audits = JsonlGatewayAuditSink(tmp_path / "audit")
    app = create_app(
        service,
        security_policy=PublicWsSecurityPolicy(
            tls_terminated=True,
            identity_provider=provider(),
        ),
        audit_sink=audits,
    )
    headers = {
        "authorization": f"Bearer {token(claims())}",
        "x-client-cert-subject": "CN=strategy-alpha",
    }
    with TestClient(app).websocket_connect("/ws/l2-book", headers=headers) as websocket:
        websocket.send_json(
            {
                "op": "subscribe",
                "source_id": "qmt",
                "stream": "l2-book",
                "symbols": ["600000.SH"],
                "depth": 10,
            }
        )
        assert websocket.receive_json()["event_type"] == "control.subscribed"
        websocket.send_json({"op": "unsubscribe"})
        assert websocket.receive_json()["event_type"] == "control.subscription_ended"
    records = audits.records()
    assert any(record.principal_id == "strategy-alpha" for record in records)
    assert "Bearer" not in str(records)


def _encode(value: object) -> str:
    return base64.urlsafe_b64encode(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).rstrip(b"=").decode()
