from __future__ import annotations

import asyncio
import base64
import json
from pathlib import Path

import pytest

from realtime.consumer.auth import ConsumerAuthenticationError, MtlsTokenProvider


def _token(expires_at: int) -> str:
    claims = base64.urlsafe_b64encode(
        json.dumps({"exp": expires_at}, separators=(",", ":")).encode()
    ).rstrip(b"=").decode()
    return f"header.{claims}.signature"


def test_provider_uses_fresh_bootstrap_then_renews_in_memory(tmp_path: Path) -> None:
    (tmp_path / "token.txt").write_text(_token(2_000), encoding="ascii")
    renewals = 0

    def renew() -> str:
        nonlocal renewals
        renewals += 1
        return _token(4_000)

    provider = MtlsTokenProvider(
        tmp_path,
        "https://realtime.example/auth/token/refresh",
        clock=lambda: 1_000,
        renewal_fetcher=renew,
    )
    assert asyncio.run(provider.access_token()) == _token(2_000)
    assert renewals == 0
    provider = MtlsTokenProvider(
        tmp_path,
        "https://realtime.example/auth/token/refresh",
        clock=lambda: 1_500,
        renewal_fetcher=renew,
    )
    assert asyncio.run(provider.access_token()) == _token(4_000)
    assert renewals == 1
    assert (tmp_path / "token.txt").read_text(encoding="ascii") == _token(2_000)


def test_provider_rejects_non_https_or_stale_renewal(tmp_path: Path) -> None:
    with pytest.raises(ConsumerAuthenticationError, match="URL"):
        MtlsTokenProvider(tmp_path, "http://realtime.example/auth/token/refresh")
    (tmp_path / "token.txt").write_text(_token(1), encoding="ascii")
    provider = MtlsTokenProvider(
        tmp_path,
        "https://realtime.example/auth/token/refresh",
        clock=lambda: 1_000,
        renewal_fetcher=lambda: _token(1_500),
    )
    with pytest.raises(ConsumerAuthenticationError, match="not fresh"):
        asyncio.run(provider.access_token())


def test_invalidate_forces_renewal_even_when_bootstrap_is_fresh(tmp_path: Path) -> None:
    (tmp_path / "token.txt").write_text(_token(4_000), encoding="ascii")
    renewals = 0

    def renew() -> str:
        nonlocal renewals
        renewals += 1
        return _token(5_000)

    provider = MtlsTokenProvider(
        tmp_path,
        "https://realtime.example/auth/token/refresh",
        clock=lambda: 1_000,
        renewal_fetcher=renew,
    )
    assert asyncio.run(provider.access_token()) == _token(4_000)
    provider.invalidate()
    assert asyncio.run(provider.access_token()) == _token(5_000)
    assert renewals == 1
