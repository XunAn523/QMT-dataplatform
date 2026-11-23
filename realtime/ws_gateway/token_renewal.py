"""mTLS-authenticated, server-entitled short-lived JWT renewal."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import secrets
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

from realtime.streaming.contracts import StreamKind


_CONSUMER_ID = re.compile(r"[a-z0-9][a-z0-9-]{1,62}")
_MAX_TOKEN_TTL_SECONDS = 86_400


class TokenRenewalError(ValueError):
    """A renewal request is unauthorised or its server-owned record is invalid."""


@dataclass(frozen=True)
class RenewedAccessToken:
    access_token: str = field(repr=False)
    expires_at_epoch: int
    expires_in_seconds: int


@dataclass(frozen=True)
class MtlsTokenRenewalService:
    """Issue finite JWTs only for explicitly enabled, mTLS-bound consumers."""

    secret: bytes = field(repr=False)
    issuer: str
    audience: str
    registry_root: Path
    clock: Callable[[], float] = field(default=time.time, repr=False, compare=False)

    def __post_init__(self) -> None:
        if len(self.secret) < 32 or not self.issuer or not self.audience:
            raise TokenRenewalError("token renewal service configuration is invalid")
        if not self.registry_root.is_absolute():
            raise TokenRenewalError("token renewal registry path must be absolute")

    def issue(self, client_certificate_subject: str | None) -> RenewedAccessToken:
        consumer_id = _consumer_id_from_subject(client_certificate_subject)
        entitlement = self._load_entitlement(consumer_id)
        if entitlement.get("enabled") is not True:
            raise TokenRenewalError("consumer token renewal is not enabled")
        if entitlement.get("consumer_id") != consumer_id:
            raise TokenRenewalError("consumer token renewal record is invalid")
        mtls_subject = entitlement.get("mtls_subject")
        if mtls_subject != client_certificate_subject:
            raise TokenRenewalError("consumer certificate identity does not match")

        sources = _text_list(entitlement.get("sources"), "sources")
        streams = _text_list(entitlement.get("streams"), "streams")
        try:
            tuple(StreamKind(value) for value in streams)
        except ValueError as error:
            raise TokenRenewalError("consumer stream entitlement is invalid") from error
        symbols_value = entitlement.get("symbols")
        symbols = (
            None
            if symbols_value is None
            else _text_list(symbols_value, "symbols", allow_empty=True)
        )
        periods = _text_list(entitlement.get("periods", []), "periods", allow_empty=True)
        max_depth = entitlement.get("max_depth")
        ttl = entitlement.get("token_ttl_seconds")
        if (
            not isinstance(max_depth, int)
            or isinstance(max_depth, bool)
            or max_depth <= 0
            or not isinstance(ttl, int)
            or isinstance(ttl, bool)
            or not 60 <= ttl <= _MAX_TOKEN_TTL_SECONDS
        ):
            raise TokenRenewalError("consumer token renewal record is invalid")

        now = int(self.clock())
        claims = {
            "iss": self.issuer,
            "aud": self.audience,
            "sub": consumer_id,
            "mtls_sub": mtls_subject,
            "iat": now,
            "nbf": now - 5,
            "exp": now + ttl,
            "jti": secrets.token_urlsafe(18),
            "sources": sources,
            "streams": streams,
            "symbols": symbols,
            "max_depth": max_depth,
            "periods": periods,
        }
        token = _sign_hs256(claims, self.secret)
        return RenewedAccessToken(
            access_token=token,
            expires_at_epoch=now + ttl,
            expires_in_seconds=ttl,
        )

    def _load_entitlement(self, consumer_id: str) -> dict[str, object]:
        root = self.registry_root.resolve()
        path = (root / f"{consumer_id}.json").resolve()
        if path.parent != root:
            raise TokenRenewalError("consumer token renewal record is invalid")
        try:
            raw = path.read_bytes()
        except OSError as error:
            raise TokenRenewalError("consumer token renewal is not enabled") from error
        if len(raw) > 16_384:
            raise TokenRenewalError("consumer token renewal record is invalid")
        try:
            document = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise TokenRenewalError("consumer token renewal record is invalid") from error
        if not isinstance(document, dict) or document.get("version") != 1:
            raise TokenRenewalError("consumer token renewal record is invalid")
        return document


def _consumer_id_from_subject(subject: str | None) -> str:
    if subject is None or not subject.startswith("CN="):
        raise TokenRenewalError("verified client certificate identity is required")
    consumer_id = subject[3:]
    if _CONSUMER_ID.fullmatch(consumer_id) is None:
        raise TokenRenewalError("verified client certificate identity is invalid")
    return consumer_id


def _text_list(value: object, name: str, *, allow_empty: bool = False) -> list[str]:
    if (
        not isinstance(value, list)
        or not allow_empty
        and not value
        or any(not isinstance(item, str) or not item for item in value)
    ):
        raise TokenRenewalError(f"consumer {name} entitlement is invalid")
    return value


def _encode(value: object) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(payload).rstrip(b"=").decode("ascii")


def _sign_hs256(claims: dict[str, object], secret: bytes) -> str:
    header = _encode({"alg": "HS256", "typ": "JWT"})
    payload = _encode(claims)
    signed = f"{header}.{payload}".encode("ascii")
    signature = base64.urlsafe_b64encode(
        hmac.new(secret, signed, hashlib.sha256).digest()
    ).rstrip(b"=").decode("ascii")
    return f"{header}.{payload}.{signature}"


__all__ = [
    "MtlsTokenRenewalService",
    "RenewedAccessToken",
    "TokenRenewalError",
]
