"""In-memory mTLS access-token renewal for long-running consumers."""

from __future__ import annotations

import asyncio
import base64
import json
import ssl
import time
import urllib.request
from pathlib import Path
from typing import Callable
from urllib.parse import urlsplit


class ConsumerAuthenticationError(RuntimeError):
    """Consumer credentials are missing, invalid, or rejected by the server."""


class MtlsTokenProvider:
    """Cache a finite JWT in memory and renew it with the independent mTLS identity."""

    def __init__(
        self,
        credential_root: Path,
        renewal_url: str,
        *,
        refresh_margin_seconds: int = 600,
        request_timeout_seconds: float = 5.0,
        clock: Callable[[], float] = time.time,
        renewal_fetcher: Callable[[], str] | None = None,
    ) -> None:
        parsed = urlsplit(renewal_url)
        if (
            parsed.scheme != "https"
            or not parsed.netloc
            or parsed.path != "/auth/token/refresh"
            or parsed.query
            or parsed.fragment
        ):
            raise ConsumerAuthenticationError("token renewal URL is invalid")
        if refresh_margin_seconds < 60 or request_timeout_seconds <= 0:
            raise ConsumerAuthenticationError("token renewal timing is invalid")
        self._root = credential_root.resolve()
        self._renewal_url = renewal_url
        self._refresh_margin = refresh_margin_seconds
        self._request_timeout = request_timeout_seconds
        self._clock = clock
        self._renewal_fetcher = renewal_fetcher or self._renew_over_mtls
        self._lock = asyncio.Lock()
        self._token: str | None = None
        self._force_refresh = False

    async def access_token(self) -> str:
        """Return a fresh token without persisting a renewed bearer credential."""
        if not self._force_refresh and self._is_fresh(self._token):
            assert self._token is not None
            return self._token
        async with self._lock:
            if not self._force_refresh and self._is_fresh(self._token):
                assert self._token is not None
                return self._token
            if self._token is None and not self._force_refresh:
                self._token = await asyncio.to_thread(self._load_bootstrap_token)
                if self._is_fresh(self._token):
                    return self._token
            renewed = await asyncio.to_thread(self._renewal_fetcher)
            if not self._is_fresh(renewed):
                raise ConsumerAuthenticationError("renewed access token is not fresh")
            self._token = renewed
            self._force_refresh = False
            return renewed

    def invalidate(self) -> None:
        """Force the next connection attempt to renew its token."""
        self._force_refresh = True

    def _load_bootstrap_token(self) -> str:
        try:
            token = (self._root / "token.txt").read_text(encoding="ascii").strip()
        except OSError as error:
            raise ConsumerAuthenticationError("bootstrap access token cannot be read") from error
        if not token:
            raise ConsumerAuthenticationError("bootstrap access token is empty")
        return token

    def _renew_over_mtls(self) -> str:
        context = ssl.create_default_context(cafile=str(self._root / "ca-cert.pem"))
        try:
            context.load_cert_chain(
                certfile=str(self._root / "client-cert.pem"),
                keyfile=str(self._root / "client-key.pem"),
            )
            request = urllib.request.Request(
                self._renewal_url,
                data=b"",
                method="POST",
                headers={"Accept": "application/json"},
            )
            with urllib.request.urlopen(
                request, context=context, timeout=self._request_timeout
            ) as response:
                payload = response.read(65_537)
        except (OSError, ssl.SSLError) as error:
            raise ConsumerAuthenticationError("mTLS token renewal failed") from error
        if len(payload) > 65_536:
            raise ConsumerAuthenticationError("token renewal response is too large")
        try:
            document = json.loads(payload)
            token = document["access_token"]
        except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError) as error:
            raise ConsumerAuthenticationError("token renewal response is invalid") from error
        if not isinstance(token, str) or not token:
            raise ConsumerAuthenticationError("token renewal response is invalid")
        return token

    def _is_fresh(self, token: str | None) -> bool:
        if token is None:
            return False
        try:
            sections = token.split(".")
            if len(sections) != 3:
                return False
            encoded = sections[1]
            claims = json.loads(
                base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4))
            )
            expires_at = claims.get("exp")
            return (
                isinstance(expires_at, int)
                and not isinstance(expires_at, bool)
                and expires_at > int(self._clock()) + self._refresh_margin
            )
        except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
            return False


__all__ = ["ConsumerAuthenticationError", "MtlsTokenProvider"]
