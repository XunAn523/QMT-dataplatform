from __future__ import annotations

from realtime.ws_gateway.security import HmacJwtIdentityProvider
from scripts.security.issue_realtime_consumer_token import issue_token


def test_issued_consumer_token_is_finite_and_mtls_bound() -> None:
    secret = b"s" * 32
    token = issue_token(
        secret=secret,
        issuer="issuer",
        audience="audience",
        subject="consumer-a",
        mtls_subject="CN=consumer-a",
        ttl_seconds=300,
        now=1_000,
    )
    provider = HmacJwtIdentityProvider(
        secret=secret,
        issuer="issuer",
        audience="audience",
        clock=lambda: 1_001,
    )
    principal = provider.authenticate(f"Bearer {token}", "CN=consumer-a")
    assert principal is not None
    assert principal.principal_id == "consumer-a"
    assert principal.allowed_sources == {"qmt"}
    assert provider.authenticate(f"Bearer {token}", "CN=other") is None
