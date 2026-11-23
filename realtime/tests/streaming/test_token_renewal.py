from __future__ import annotations

import base64
import json
from pathlib import Path

from fastapi.testclient import TestClient

from realtime.streaming import FeedKind, RealtimeService, SourceCapability, SourceCatalog
from realtime.ws_gateway import create_app
from realtime.ws_gateway.security import HmacJwtIdentityProvider, PublicWsSecurityPolicy
from realtime.ws_gateway.token_renewal import MtlsTokenRenewalService


SECRET = b"renewal-test-secret-with-at-least-32-bytes"


def _registry(root: Path, *, enabled: bool = True) -> None:
    root.mkdir()
    (root / "consumer-a.json").write_text(
        json.dumps(
            {
                "version": 1,
                "enabled": enabled,
                "consumer_id": "consumer-a",
                "mtls_subject": "CN=consumer-a",
                "token_ttl_seconds": 86_400,
                "sources": ["qmt"],
                "streams": ["raw", "l2-book", "bars"],
                "symbols": None,
                "max_depth": 10,
                "periods": ["1m", "5m", "15m", "30m", "60m"],
            }
        ),
        encoding="utf-8",
    )


def _claims(token: str) -> dict[str, object]:
    encoded = token.split(".")[1]
    return json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)))


def _app(root: Path):
    service = RealtimeService(
        catalog=SourceCatalog(
            (SourceCapability("qmt", True, frozenset({FeedKind.L2_QUOTE}), 10),)
        )
    )
    renewal = MtlsTokenRenewalService(
        secret=SECRET,
        issuer="issuer",
        audience="audience",
        registry_root=root,
        clock=lambda: 1_000,
    )
    policy = PublicWsSecurityPolicy(
        tls_terminated=True,
        identity_provider=HmacJwtIdentityProvider(
            secret=SECRET,
            issuer="issuer",
            audience="audience",
            clock=lambda: 1_001,
        ),
        allow_raw=True,
    )
    return create_app(service, security_policy=policy, token_renewal_service=renewal)


def test_enabled_mtls_identity_renews_finite_server_entitled_token(tmp_path: Path) -> None:
    root = tmp_path / "registry"
    _registry(root)
    response = TestClient(_app(root)).post(
        "/auth/token/refresh", headers={"x-client-cert-subject": "CN=consumer-a"}
    )
    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    document = response.json()
    assert document["expires_in"] == 86_400
    claims = _claims(document["access_token"])
    assert claims["exp"] == 87_400
    assert claims["sub"] == "consumer-a"
    assert claims["mtls_sub"] == "CN=consumer-a"
    assert claims["streams"] == ["raw", "l2-book", "bars"]
    provider = HmacJwtIdentityProvider(
        secret=SECRET, issuer="issuer", audience="audience", clock=lambda: 1_001
    )
    assert provider.authenticate(
        f'Bearer {document["access_token"]}', "CN=consumer-a"
    ) is not None


def test_unknown_disabled_or_spoofed_identity_cannot_renew(tmp_path: Path) -> None:
    root = tmp_path / "registry"
    _registry(root, enabled=False)
    client = TestClient(_app(root))
    for subject in ("CN=consumer-a", "CN=unknown", "CN=../../consumer-a", None):
        headers = {} if subject is None else {"x-client-cert-subject": subject}
        response = client.post("/auth/token/refresh", headers=headers)
        assert response.status_code == 403
        assert "token" not in response.json()


def test_refresh_endpoint_does_not_accept_get(tmp_path: Path) -> None:
    root = tmp_path / "registry"
    _registry(root)
    assert TestClient(_app(root)).get("/auth/token/refresh").status_code == 405
