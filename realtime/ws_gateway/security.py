"""Server-owned authentication, quota, and audit policy for public realtime WS."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from dataclasses import dataclass, field
from threading import Lock
from typing import Callable, Protocol

from realtime.streaming.contracts import StreamKind, SubscriptionRequest


class GatewaySecurityError(ValueError):
    """A public gateway security policy or request is invalid."""


@dataclass(frozen=True)
class GatewayPrincipal:
    """Verified identity and its finite subscription entitlement."""

    principal_id: str
    allowed_sources: frozenset[str]
    allowed_streams: frozenset[StreamKind]
    allowed_symbols: frozenset[str] | None = None
    max_depth: int = 10
    allowed_periods: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        if (
            not self.principal_id
            or not self.allowed_sources
            or not self.allowed_streams
            or self.max_depth <= 0
        ):
            raise GatewaySecurityError("gateway principal entitlement is invalid")


class GatewayIdentityProvider(Protocol):
    def authenticate(
        self, authorization_header: str | None, client_certificate_subject: str | None
    ) -> GatewayPrincipal | None:
        """Verify credentials and return a server-owned finite entitlement."""


@dataclass(frozen=True)
class HmacJwtIdentityProvider:
    """Strict HS256 JWT verifier, optionally bound to a trusted mTLS subject header."""

    secret: bytes = field(repr=False)
    issuer: str
    audience: str
    require_mtls: bool = True
    clock: Callable[[], float] = field(default=time.time, repr=False, compare=False)

    def __post_init__(self) -> None:
        if len(self.secret) < 32 or not self.issuer or not self.audience:
            raise GatewaySecurityError("JWT verifier configuration is invalid")

    def authenticate(
        self, authorization_header: str | None, client_certificate_subject: str | None
    ) -> GatewayPrincipal | None:
        if (
            authorization_header is None
            or not authorization_header.startswith("Bearer ")
            or self.require_mtls
            and not client_certificate_subject
        ):
            return None
        token = authorization_header[7:]
        try:
            encoded_header, encoded_claims, encoded_signature = token.split(".")
            header = _jwt_json(encoded_header)
            claims = _jwt_json(encoded_claims)
            signed = f"{encoded_header}.{encoded_claims}".encode("ascii")
            signature = _base64url_decode(encoded_signature)
            expected = hmac.new(self.secret, signed, hashlib.sha256).digest()
            now = int(self.clock())
            if (
                header != {"alg": "HS256", "typ": "JWT"}
                or not hmac.compare_digest(signature, expected)
                or claims.get("iss") != self.issuer
                or not _audience_matches(claims.get("aud"), self.audience)
                or not isinstance(claims.get("sub"), str)
                or not claims["sub"]
                or not isinstance(claims.get("exp"), int)
                or now >= claims["exp"]
                or not isinstance(claims.get("nbf", 0), int)
                or now < claims.get("nbf", 0)
            ):
                return None
            if self.require_mtls and claims.get("mtls_sub") != client_certificate_subject:
                return None
            sources = _text_set(claims.get("sources"))
            streams = frozenset(StreamKind(item) for item in _text_set(claims.get("streams")))
            symbols_value = claims.get("symbols")
            symbols = None if symbols_value is None else _text_set(symbols_value)
            periods_value = claims.get("periods", [])
            periods = _text_set(periods_value, allow_empty=True)
            max_depth = claims.get("max_depth", 10)
            if not isinstance(max_depth, int) or isinstance(max_depth, bool):
                return None
            return GatewayPrincipal(
                principal_id=claims["sub"],
                allowed_sources=sources,
                allowed_streams=streams,
                allowed_symbols=symbols,
                max_depth=max_depth,
                allowed_periods=periods,
            )
        except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError):
            return None


@dataclass(frozen=True)
class TrustedIntranetIdentityProvider:
    """Grant one shared entitlement after the network boundary admitted the client.

    This provider deliberately ignores consumer-supplied identity headers.  It is
    only valid behind an ingress that is bound to an approved private address.
    Request-size, stream and slow-consumer protections remain enforced by
    ``PublicWsSecurityPolicy``.
    """

    principal_id: str = "trusted-intranet"
    allowed_sources: frozenset[str] = frozenset({"qmt"})
    allowed_streams: frozenset[StreamKind] = frozenset(StreamKind)
    max_depth: int = 10
    allowed_periods: frozenset[str] = frozenset(
        {"1m", "5m", "15m", "30m", "60m"}
    )

    def authenticate(
        self, authorization_header: str | None, client_certificate_subject: str | None
    ) -> GatewayPrincipal | None:
        del authorization_header, client_certificate_subject
        return GatewayPrincipal(
            principal_id=self.principal_id,
            allowed_sources=self.allowed_sources,
            allowed_streams=self.allowed_streams,
            allowed_symbols=None,
            max_depth=self.max_depth,
            allowed_periods=self.allowed_periods,
        )


@dataclass(frozen=True)
class _StaticBearerIdentityProvider:
    token: str = field(repr=False)
    allow_raw: bool

    def authenticate(
        self, authorization_header: str | None, client_certificate_subject: str | None
    ) -> GatewayPrincipal | None:
        if (
            authorization_header is None
            or not authorization_header.startswith("Bearer ")
            or not hmac.compare_digest(authorization_header[7:], self.token)
        ):
            return None
        streams = {StreamKind.L2_BOOK, StreamKind.BARS}
        if self.allow_raw:
            streams.add(StreamKind.RAW)
        return GatewayPrincipal(
            principal_id="static-bearer",
            allowed_sources=frozenset({"qmt"}),
            allowed_streams=frozenset(streams),
            allowed_periods=frozenset({"1m", "5m", "15m", "30m", "60m"}),
        )


@dataclass(frozen=True)
class PublicWsSecurityPolicy:
    """Immutable edge limits plus exactly one server-side identity verifier."""

    tls_terminated: bool
    bearer_token: str | None = field(default=None, repr=False)
    identity_provider: GatewayIdentityProvider | None = field(
        default=None, repr=False, compare=False
    )
    allow_raw: bool = False
    # Zero disables the application-level aggregate cap.  It does not bypass
    # bounded per-connection queues, send timeouts, cgroup limits or OS limits.
    max_connections: int = 100
    max_symbols: int = 100
    max_feeds: int = 4
    max_periods: int = 5
    max_message_bytes: int = 1_048_576
    max_bytes_per_second: int = 10_485_760
    heartbeat_interval_seconds: float = 15.0
    send_timeout_seconds: float = 2.0
    subscribe_timeout_seconds: float = 5.0
    resume_secret: bytes | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        if (self.bearer_token is None) == (self.identity_provider is None):
            raise GatewaySecurityError(
                "public WS requires exactly one bearer token or identity provider"
            )
        if self.bearer_token is not None and not self.bearer_token:
            raise GatewaySecurityError("public WS bearer token must be non-empty")
        if (
            not isinstance(self.max_connections, int)
            or isinstance(self.max_connections, bool)
            or self.max_connections < 0
        ):
            raise GatewaySecurityError(
                "public WS connection limit must be zero or a positive integer"
            )
        integer_limits = (
            self.max_symbols,
            self.max_feeds,
            self.max_periods,
            self.max_message_bytes,
            self.max_bytes_per_second,
        )
        if any(
            not isinstance(value, int) or isinstance(value, bool) or value <= 0
            for value in integer_limits
        ):
            raise GatewaySecurityError("public WS integer limits must be positive")
        if (
            self.heartbeat_interval_seconds <= 0
            or self.send_timeout_seconds <= 0
            or self.subscribe_timeout_seconds <= 0
        ):
            raise GatewaySecurityError("public WS heartbeat and send timeouts must be positive")
        if self.resume_secret is not None and len(self.resume_secret) < 32:
            raise GatewaySecurityError("resume token secret must contain at least 32 bytes")

    def authenticate(
        self,
        authorization_header: str | None,
        client_certificate_subject: str | None = None,
    ) -> GatewayPrincipal | None:
        provider = self.identity_provider
        if provider is None:
            assert self.bearer_token is not None
            provider = _StaticBearerIdentityProvider(self.bearer_token, self.allow_raw)
        return provider.authenticate(authorization_header, client_certificate_subject)

    def authorized(self, authorization_header: str | None) -> bool:
        return self.authenticate(authorization_header) is not None

    def validate_request(
        self, request: SubscriptionRequest, principal: GatewayPrincipal | None = None
    ) -> None:
        if len(request.symbols) > self.max_symbols:
            raise GatewaySecurityError("subscription symbol quota exceeded")
        if len(request.feeds) > self.max_feeds:
            raise GatewaySecurityError("subscription feed quota exceeded")
        if len(request.periods) > self.max_periods:
            raise GatewaySecurityError("subscription period quota exceeded")
        if request.stream is StreamKind.RAW and not self.allow_raw:
            raise GatewaySecurityError("principal is not authorized for raw payload access")
        if principal is None:
            return
        if request.source_id not in principal.allowed_sources:
            raise GatewaySecurityError("principal is not authorized for source")
        if request.stream not in principal.allowed_streams:
            raise GatewaySecurityError("principal is not authorized for stream")
        if principal.allowed_symbols is not None and not set(request.symbols) <= principal.allowed_symbols:
            raise GatewaySecurityError("principal is not authorized for symbol")
        if request.depth is not None and request.depth > principal.max_depth:
            raise GatewaySecurityError("principal depth entitlement exceeded")
        if request.periods and not set(request.periods) <= principal.allowed_periods:
            raise GatewaySecurityError("principal is not authorized for period")

    def issue_resume_token(
        self,
        *,
        principal: GatewayPrincipal,
        source_id: str,
        stream: StreamKind,
        event_id: str,
        source_generation: object,
    ) -> str:
        if self.resume_secret is None:
            raise GatewaySecurityError("production resume token secret is unavailable")
        body = json.dumps(
            {
                "v": 1,
                "p": principal.principal_id,
                "s": source_id,
                "t": stream.value,
                "e": event_id,
                "g": source_generation,
            },
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        encoded = base64.urlsafe_b64encode(body).rstrip(b"=").decode("ascii")
        signature = hmac.new(self.resume_secret, encoded.encode("ascii"), hashlib.sha256).digest()
        return encoded + "." + base64.urlsafe_b64encode(signature).rstrip(b"=").decode("ascii")

    def verify_resume_token(
        self,
        token: str,
        *,
        principal: GatewayPrincipal,
        source_id: str,
        stream: StreamKind,
    ) -> str:
        if self.resume_secret is None:
            raise GatewaySecurityError("production resume token secret is unavailable")
        try:
            encoded, encoded_signature = token.split(".")
            signature = _base64url_decode(encoded_signature)
            expected = hmac.new(
                self.resume_secret, encoded.encode("ascii"), hashlib.sha256
            ).digest()
            document = json.loads(_base64url_decode(encoded))
        except (ValueError, UnicodeError, json.JSONDecodeError) as error:
            raise GatewaySecurityError("resume token is invalid") from error
        if (
            not hmac.compare_digest(signature, expected)
            or not isinstance(document, dict)
            or document.get("v") != 1
            or document.get("p") != principal.principal_id
            or document.get("s") != source_id
            or document.get("t") != stream.value
            or not isinstance(document.get("e"), str)
            or not document["e"]
            or not isinstance(document.get("g"), int)
        ):
            raise GatewaySecurityError("resume token identity does not match subscription")
        return str(document["e"])


@dataclass(frozen=True)
class GatewayAuditRecord:
    action: str
    source_id: str | None
    stream: str
    occurred_at_utc_ns: int
    outcome: str
    reason: str | None = None
    principal_id: str | None = None


class GatewayAuditSink(Protocol):
    def record(self, event: GatewayAuditRecord) -> None:
        """Store one credential-free public gateway audit event."""


class InMemoryGatewayAuditSink:
    def __init__(self) -> None:
        self._records: list[GatewayAuditRecord] = []
        self._lock = Lock()

    def record(self, event: GatewayAuditRecord) -> None:
        with self._lock:
            self._records.append(event)

    def records(self) -> tuple[GatewayAuditRecord, ...]:
        with self._lock:
            return tuple(self._records)


class ConnectionLimiter:
    """Process-local aggregate cap; capacity zero means no policy cap."""

    def __init__(self, capacity: int) -> None:
        self._capacity = capacity
        self._active = 0
        self._lock = Lock()

    def acquire(self) -> bool:
        with self._lock:
            if self._capacity and self._active >= self._capacity:
                return False
            self._active += 1
            return True

    def release(self) -> None:
        with self._lock:
            if self._active <= 0:
                raise GatewaySecurityError("public WS connection limiter underflow")
            self._active -= 1

    @property
    def active(self) -> int:
        with self._lock:
            return self._active


def sanitized_reason(error: Exception) -> str:
    """Return only policy messages that never include credentials or payloads."""
    return str(error)


def _base64url_decode(value: str) -> bytes:
    if not value or any(character not in "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_" for character in value):
        raise ValueError("invalid base64url")
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def _jwt_json(value: str) -> dict[str, object]:
    decoded = json.loads(_base64url_decode(value))
    if not isinstance(decoded, dict):
        raise ValueError("JWT section is not an object")
    return decoded


def _audience_matches(value: object, expected: str) -> bool:
    return value == expected or isinstance(value, list) and expected in value


def _text_set(value: object, *, allow_empty: bool = False) -> frozenset[str]:
    if (
        not isinstance(value, list)
        or not allow_empty
        and not value
        or any(not isinstance(item, str) or not item for item in value)
    ):
        raise ValueError("JWT entitlement is invalid")
    return frozenset(value)


__all__ = [
    "ConnectionLimiter",
    "GatewayAuditRecord",
    "GatewayAuditSink",
    "GatewayIdentityProvider",
    "GatewayPrincipal",
    "GatewaySecurityError",
    "HmacJwtIdentityProvider",
    "InMemoryGatewayAuditSink",
    "PublicWsSecurityPolicy",
    "TrustedIntranetIdentityProvider",
    "sanitized_reason",
]
