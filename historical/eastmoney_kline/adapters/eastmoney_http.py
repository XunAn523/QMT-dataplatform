"""Conservative Eastmoney HTTP adapter.

The adapter deliberately does not contain proxy rotation, browser impersonation,
cookies, account rotation, CAPTCHA solving, or access-control bypasses.  Network
access is fail-closed behind an explicit authorization gate.
"""

from __future__ import annotations

import hashlib
import json
import random
import re
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Callable, Mapping
from urllib import error as urllib_error
from urllib import parse as urllib_parse
from urllib import request as urllib_request

import httpx

EASTMONEY_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
ALLOWED_HOST = "push2his.eastmoney.com"
ALLOWED_KLT = frozenset({"1", "5", "15", "30", "60", "101", "102", "103"})
ALLOWED_FQT = frozenset({"0", "1", "2"})
MAX_RESPONSE_BYTES = 4 * 1024 * 1024
REQUEST_UT = "fa5fd1943c7b386f172d6893dbfba10b"
REQUEST_LIMIT = "500"
REQUEST_SAMPLE_LIMIT = "460"
_SECID_RE = re.compile(r"^[0-9]+\.[0-9]{6}$")
_ACCESS_MARKERS = (
    b"captcha",
    b"verifycode",
    b"access denied",
    "验证码".encode(),
    "访问受限".encode(),
    "安全验证".encode(),
)


class EastmoneyError(RuntimeError):
    """Base class for classified source failures."""


class AuthorizationRequired(EastmoneyError):
    """Raised before I/O when data-source authorization is absent."""


class AccessControlStop(EastmoneyError):
    """Non-retryable access-control response; the adapter remains stopped."""


class SourceRateLimited(EastmoneyError):
    """429 response; callers must not retry before ``retry_after_seconds``."""

    def __init__(self, retry_after_seconds: int) -> None:
        self.retry_after_seconds = retry_after_seconds
        super().__init__(f"source rate limited; retry after {retry_after_seconds}s")


class RetryExhausted(EastmoneyError):
    """Retryable transport/server errors exceeded the finite retry budget."""


class InvalidSourceResponse(EastmoneyError):
    """A response was empty, oversized, non-JSON, or structurally invalid."""


@dataclass(frozen=True)
class AccessPolicy:
    authorization_status: str = "unapproved"
    authorization_evidence: str = ""
    risk_acknowledgement: str = ""
    operation_scope: str = "single_request"
    contact: str = ""
    qps: float = 0.5
    connect_timeout_seconds: float = 5.0
    read_timeout_seconds: float = 15.0
    max_retries: int = 2

    def assert_network_allowed(self) -> None:
        approved = self.authorization_status == "approved" and self.authorization_evidence.strip()
        accepted_probe = (
            self.authorization_status == "risk_accepted"
            and self.risk_acknowledgement.strip()
            and self.operation_scope == "single_day_probe"
        )
        if not approved and not accepted_probe:
            raise AuthorizationRequired(
                "network access requires approved authorization evidence, or an explicit "
                "single-day probe risk acknowledgement"
            )
        if not self.contact.strip():
            raise AuthorizationRequired("an honest User-Agent contact is required")
        if not (0 < self.qps <= 0.5):
            raise ValueError("qps must be greater than 0 and no more than 0.5")
        if not (0 <= self.max_retries <= 2):
            raise ValueError("max_retries must be between 0 and 2")


@dataclass(frozen=True)
class KlineRequest:
    secid: str
    klt: str
    fqt: str
    begin: date
    end: date

    def as_params(self) -> dict[str, str]:
        if not _SECID_RE.fullmatch(self.secid):
            raise ValueError("secid must come from the controlled catalog (for example 1.600000)")
        if self.klt not in ALLOWED_KLT:
            raise ValueError(f"unsupported klt: {self.klt}")
        if self.fqt not in ALLOWED_FQT:
            raise ValueError(f"unsupported fqt: {self.fqt}")
        if self.end < self.begin:
            raise ValueError("end date must not be before begin date")
        max_days = 31 if self.klt in {"1", "5", "15", "30", "60"} else 366
        if (self.end - self.begin).days > max_days:
            raise ValueError(f"request range exceeds the {max_days}-day per-request limit")
        if self.klt == "1":
            begin_value = f"{self.begin:%Y%m%d}093000"
            end_value = f"{self.end:%Y%m%d}150000"
        else:
            begin_value = self.begin.strftime("%Y%m%d")
            end_value = self.end.strftime("%Y%m%d")
        params = {
            "secid": self.secid,
            "fields1": "f1,f2,f3,f4,f5,f6",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
            "klt": self.klt,
            "fqt": self.fqt,
            "beg": begin_value,
            "end": end_value,
            "ut": REQUEST_UT,
            "lmt": REQUEST_LIMIT,
        }
        if self.klt != "5":
            params["smplmt"] = REQUEST_SAMPLE_LIMIT
        return params


@dataclass(frozen=True)
class FetchResult:
    body: dict
    raw_payload: bytes
    response_sha256: str
    response_bytes: int
    parameter_fingerprint: str
    attempts: int


class _RateLimiter:
    def __init__(
        self,
        qps: float,
        *,
        clock: Callable[[], float],
        sleep: Callable[[float], None],
    ) -> None:
        self._interval = 1.0 / qps
        self._clock = clock
        self._sleep = sleep
        self._lock = threading.Lock()
        self._last_started: float | None = None

    def wait(self) -> None:
        with self._lock:
            now = self._clock()
            if self._last_started is not None:
                delay = self._interval - (now - self._last_started)
                if delay > 0:
                    self._sleep(delay)
                    now = self._clock()
            self._last_started = now


class EastmoneyHttpAdapter:
    """Single allowlisted HTTP adapter with finite retries and stop semantics."""

    def __init__(
        self,
        policy: AccessPolicy,
        *,
        client: httpx.Client | None = None,
        opener=None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        jitter: Callable[[], float] = random.random,
    ) -> None:
        policy.assert_network_allowed()
        self._policy = policy
        self._clock = clock
        self._sleep = sleep
        self._jitter = jitter
        self._limiter = _RateLimiter(policy.qps, clock=clock, sleep=sleep)
        self._stopped_reason = ""
        self._blocked_until = 0.0
        if client is not None and opener is not None:
            raise ValueError("client and opener are mutually exclusive")
        self._client = client
        self._opener = opener
        if self._client is None and self._opener is None:
            self._opener = urllib_request.build_opener(
                urllib_request.ProxyHandler({}), _NoRedirect()
            )

    def close(self) -> None:
        return None

    def __enter__(self) -> EastmoneyHttpAdapter:
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()

    def fetch(self, request: KlineRequest) -> FetchResult:
        params = request.as_params()
        fingerprint = _fingerprint(params)
        last_error: Exception | None = None

        for attempt in range(1, self._policy.max_retries + 2):
            self._assert_source_available()
            self._limiter.wait()
            try:
                headers = {
                    "Accept": "application/json",
                    "Referer": "https://quote.eastmoney.com/",
                    "User-Agent": f"data-platform-eastmoney-kline/0.1 ({self._policy.contact})",
                }
                if self._client is None:
                    response = self._urllib_response(params, headers)
                    return self._classify_response(response, fingerprint, attempt)
                with self._client.stream(
                    "GET", EASTMONEY_URL, params=params, headers=headers
                ) as response:
                    return self._classify_response(response, fingerprint, attempt)
            except httpx.TransportError as exc:
                last_error = exc
            except RetryExhausted as exc:
                last_error = exc

            if attempt <= self._policy.max_retries:
                base = (5.0, 20.0)[attempt - 1]
                self._sleep(base + self._jitter())

        raise RetryExhausted(f"retry budget exhausted: {type(last_error).__name__}")

    def _urllib_response(
        self, params: Mapping[str, str], headers: Mapping[str, str]
    ) -> httpx.Response:
        url = f"{EASTMONEY_URL}?{urllib_parse.urlencode(params)}"
        http_request = urllib_request.Request(url, headers=dict(headers), method="GET")
        try:
            with self._opener.open(
                http_request, timeout=self._policy.read_timeout_seconds
            ) as response:
                payload = response.read(MAX_RESPONSE_BYTES + 1)
                return httpx.Response(
                    int(response.status),
                    headers=dict(response.headers.items()),
                    content=payload,
                    request=httpx.Request("GET", url, headers=headers),
                )
        except urllib_error.HTTPError as exc:
            payload = exc.read(MAX_RESPONSE_BYTES + 1)
            return httpx.Response(
                int(exc.code),
                headers=dict(exc.headers.items()),
                content=payload,
                request=httpx.Request("GET", url, headers=headers),
            )
        except (urllib_error.URLError, OSError) as exc:
            raise httpx.TransportError(str(exc)) from exc

    def _assert_source_available(self) -> None:
        if self._stopped_reason:
            raise AccessControlStop(self._stopped_reason)
        remaining = self._blocked_until - self._clock()
        if remaining > 0:
            raise SourceRateLimited(max(1, int(remaining)))

    def _classify_response(
        self,
        response: httpx.Response,
        fingerprint: str,
        attempt: int,
    ) -> FetchResult:
        host = response.request.url.host
        if response.request.url.scheme != "https" or host != ALLOWED_HOST:
            self._stopped_reason = "response escaped the HTTPS domain allowlist"
            raise AccessControlStop(self._stopped_reason)

        status = response.status_code
        if status in {401, 403}:
            self._stopped_reason = f"HTTP {status} requires authorization review"
            raise AccessControlStop(self._stopped_reason)
        if status == 429:
            delay = _retry_after_seconds(response.headers.get("Retry-After"))
            self._blocked_until = self._clock() + delay
            raise SourceRateLimited(delay)
        if 500 <= status <= 599:
            raise RetryExhausted(f"temporary upstream HTTP {status}")
        if status != 200:
            raise InvalidSourceResponse(f"unexpected HTTP {status}")

        payload = _read_bounded(response)
        if not payload:
            raise InvalidSourceResponse("empty response")
        lowered = payload[:65536].lower()
        if any(marker in lowered for marker in _ACCESS_MARKERS):
            self._stopped_reason = "access-control or CAPTCHA content detected"
            raise AccessControlStop(self._stopped_reason)
        try:
            body = json.loads(payload)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise InvalidSourceResponse("response is not valid JSON") from exc
        if not isinstance(body, dict):
            raise InvalidSourceResponse("response root must be an object")
        return FetchResult(
            body=body,
            raw_payload=payload,
            response_sha256=hashlib.sha256(payload).hexdigest(),
            response_bytes=len(payload),
            parameter_fingerprint=fingerprint,
            attempts=attempt,
        )


def _fingerprint(params: Mapping[str, str]) -> str:
    canonical = json.dumps(dict(sorted(params.items())), separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


class _NoRedirect(urllib_request.HTTPRedirectHandler):
    def redirect_request(self, *_args, **_kwargs):
        return None


def _read_bounded(response: httpx.Response) -> bytes:
    chunks: list[bytes] = []
    size = 0
    for chunk in response.iter_bytes():
        size += len(chunk)
        if size > MAX_RESPONSE_BYTES:
            raise InvalidSourceResponse("response exceeds 4 MiB limit")
        chunks.append(chunk)
    return b"".join(chunks)


def _retry_after_seconds(value: str | None) -> int:
    if value:
        try:
            return max(1, int(value))
        except ValueError:
            try:
                parsed = parsedate_to_datetime(value)
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                return max(1, int((parsed - datetime.now(timezone.utc)).total_seconds()))
            except (TypeError, ValueError, OverflowError):
                pass
    return 3600
