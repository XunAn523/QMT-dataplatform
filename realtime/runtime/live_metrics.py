"""Nonblocking role telemetry and a bounded Prometheus aggregation registry."""

from __future__ import annotations

import math
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from time import monotonic, time_ns
from typing import Callable, Mapping, Protocol

from realtime.runtime.zmq_live_bus import LiveMessage


METRICS_TOPIC_PREFIX = "metrics."
_NAME = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_ROLE = re.compile(r"^[a-z0-9-]{1,32}$")
_EXTERNAL_METRIC = re.compile(
    r'^data_platform_realtime_monitor_[a-z0-9_]+(?:\{[^\r\n{}]*\})? [-+0-9.eE]+$'
)


class LiveMetricsError(ValueError):
    pass


class _Publisher(Protocol):
    def try_publish(
        self, topic: str, *, sequence: int, payload: Mapping[str, object]
    ) -> bool: ...


class LiveMetricsReporter:
    """Rate-limit telemetry to one nonblocking attempt per interval."""

    def __init__(
        self,
        *,
        publisher: _Publisher,
        role: str,
        replica: str,
        interval_seconds: float = 1.0,
    ) -> None:
        if (
            not _ROLE.fullmatch(role)
            or not _ROLE.fullmatch(replica)
            or interval_seconds <= 0
        ):
            raise LiveMetricsError("live metrics reporter identity is invalid")
        self._publisher = publisher
        self._role = role
        self._replica = replica
        self._interval_seconds = interval_seconds
        self._next_report = 0.0
        self._sequence = 0

    def maybe_publish(
        self, counters: Mapping[str, int | float] | Callable[[], Mapping[str, int | float]]
    ) -> bool:
        now = monotonic()
        if now < self._next_report:
            return False
        # Avoid walking histograms/procfs and allocating JSON input at 5 Hz
        # when this reporter only sends at 1 Hz. Mapping callers stay compatible.
        normalized = _normalize_counters(counters() if callable(counters) else counters)
        self._sequence += 1
        self._next_report = now + self._interval_seconds
        return self._publisher.try_publish(
            f"{METRICS_TOPIC_PREFIX}{self._role}.{self._replica}",
            sequence=self._sequence,
            payload={
                "role": self._role,
                "replica": self._replica,
                "observed_at_utc_ns": time_ns(),
                "counters": normalized,
            },
        )


@dataclass(frozen=True)
class _Observation:
    observed_at_utc_ns: int
    received_at_monotonic: float
    counters: Mapping[str, int | float]


class LiveMetricsRegistry:
    """Keep only the latest bounded observation for each configured role replica."""

    def __init__(
        self,
        *,
        max_series: int = 64,
        stale_after_seconds: float = 15.0,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        if max_series <= 0 or stale_after_seconds <= 0:
            raise LiveMetricsError("live metrics registry bounds are invalid")
        self._max_series = max_series
        self._stale_after_seconds = stale_after_seconds
        self._clock = clock
        self._observations: dict[tuple[str, str], _Observation] = {}
        self._lock = Lock()

    def observe(self, message: LiveMessage) -> None:
        value = message.payload
        role = value.get("role")
        replica = value.get("replica")
        observed = value.get("observed_at_utc_ns")
        counters = value.get("counters")
        if (
            not message.topic.startswith(METRICS_TOPIC_PREFIX)
            or not isinstance(role, str)
            or not _ROLE.fullmatch(role)
            or not isinstance(replica, str)
            or not _ROLE.fullmatch(replica)
            or message.topic != f"{METRICS_TOPIC_PREFIX}{role}.{replica}"
            or not isinstance(observed, int)
            or isinstance(observed, bool)
            or observed <= 0
            or not isinstance(counters, dict)
        ):
            raise LiveMetricsError("live metrics envelope is invalid")
        normalized = _normalize_counters(counters)  # type: ignore[arg-type]
        key = (role, replica)
        with self._lock:
            if key not in self._observations and len(self._observations) >= self._max_series:
                raise LiveMetricsError("live metrics series bound is exhausted")
            self._observations[key] = _Observation(
                observed_at_utc_ns=observed,
                received_at_monotonic=self._clock(),
                counters=normalized,
            )

    def render_prometheus(self) -> str:
        now = self._clock()
        lines = ["# TYPE data_platform_realtime_role_up gauge"]
        with self._lock:
            observations = tuple(sorted(self._observations.items()))
        for (role, replica), observation in observations:
            labels = f'role="{role}",replica="{replica}"'
            age = max(0.0, now - observation.received_at_monotonic)
            lines.append(
                f"data_platform_realtime_role_up{{{labels}}} "
                f"{int(age <= self._stale_after_seconds)}"
            )
            lines.append(
                f"data_platform_realtime_telemetry_age_seconds{{{labels}}} {age:.6f}"
            )
            for name, value in sorted(observation.counters.items()):
                lines.append(
                    f"data_platform_realtime_{name}{{{labels}}} {_format_number(value)}"
                )
        return "\n".join(lines) + "\n"


class LiveMetricsHttpServer:
    """Small read-only Prometheus endpoint; aggregation stays in another process."""

    def __init__(
        self,
        registry: LiveMetricsRegistry,
        *,
        host: str,
        port: int,
        external_metrics_path: Path | None = None,
    ) -> None:
        if not host or port <= 0 or port > 65_535:
            raise LiveMetricsError("live metrics HTTP address is invalid")
        registry_ref = registry

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                if self.path not in {"/metrics", "/health"}:
                    self.send_error(404)
                    return
                body = (
                    (
                        registry_ref.render_prometheus()
                        + _read_external_metrics(external_metrics_path)
                    ).encode("utf-8")
                    if self.path == "/metrics"
                    else b"ok\n"
                )
                self.send_response(200)
                self.send_header(
                    "Content-Type",
                    "text/plain; version=0.0.4; charset=utf-8",
                )
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_: object) -> None:
                return

        self._server = ThreadingHTTPServer((host, port), Handler)
        self._server.daemon_threads = True

    def serve_forever(self) -> None:
        self._server.serve_forever(poll_interval=0.2)

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()


def _read_external_metrics(path: Path | None, *, maximum_bytes: int = 65_536) -> str:
    """Fail open on one bounded, prefix-restricted cold-path textfile."""
    if path is None:
        return ""
    try:
        if path.stat().st_size > maximum_bytes:
            return ""
        text = path.read_text(encoding="ascii")
    except (OSError, UnicodeError):
        return ""
    lines = [line for line in text.splitlines() if line]
    if not lines or any(_EXTERNAL_METRIC.fullmatch(line) is None for line in lines):
        return ""
    return "\n".join(lines) + "\n"


def _normalize_counters(
    counters: Mapping[str, int | float],
) -> dict[str, int | float]:
    if len(counters) > 96:
        raise LiveMetricsError("live metrics counter bound is exhausted")
    normalized: dict[str, int | float] = {}
    for name, value in counters.items():
        if not isinstance(name, str) or not _NAME.fullmatch(name):
            raise LiveMetricsError("live metrics counter name is invalid")
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(float(value))
        ):
            raise LiveMetricsError("live metrics counter value is invalid")
        normalized[name] = value
    return normalized


def _format_number(value: int | float) -> str:
    return str(value) if isinstance(value, int) else f"{value:.9g}"


__all__ = [
    "LiveMetricsError",
    "LiveMetricsRegistry",
    "LiveMetricsReporter",
    "LiveMetricsHttpServer",
    "METRICS_TOPIC_PREFIX",
    "_read_external_metrics",
]
