"""Pure validation for an inactive blue/green realtime gateway candidate."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping, Sequence
from urllib.parse import urlsplit

from realtime.control_plane import OwnerGuardSnapshot


_COMMIT = re.compile(r"[0-9a-f]{40}")
_UNIT = re.compile(r"data-platform-realtime-[a-z0-9@_.-]+\.service")
_METRIC = re.compile(
    r'^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)'
    r'(?:\{(?P<labels>[^}]*)\})?\s+(?P<value>-?[0-9]+(?:\.[0-9]+)?)$'
)
_LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="([a-zA-Z0-9_.-]+)"')
PUBLIC_PATHS = ("/ws/raw", "/ws/l2-book", "/ws/bars")


class BlueGreenError(RuntimeError):
    """A candidate is not safe to receive production traffic."""


@dataclass(frozen=True)
class BlueGreenCandidate:
    color: str
    release_commit: str
    upstream_snippet: Path
    health_urls: tuple[str, ...]
    systemd_units: tuple[str, ...]
    required_role_replicas: tuple[tuple[str, str], ...]
    expected_owner_instance_id: str
    public_paths: tuple[str, ...]
    maximum_internal_fit_p99_ns: int


def load_candidate(path: Path) -> BlueGreenCandidate:
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise BlueGreenError("blue/green candidate manifest cannot be read") from error
    if not isinstance(document, dict) or document.get("version") != "qmt-blue-green.v1":
        raise BlueGreenError("blue/green candidate manifest version is invalid")
    color = document.get("color")
    commit = document.get("release_commit")
    upstream = document.get("upstream_snippet")
    health = document.get("health_urls")
    units = document.get("systemd_units")
    roles = document.get("required_role_replicas")
    owner = document.get("expected_owner_instance_id")
    paths = document.get("public_paths")
    p99 = document.get("maximum_internal_fit_p99_ns")
    if color not in {"blue", "green"}:
        raise BlueGreenError("candidate color must be blue or green")
    if not isinstance(commit, str) or _COMMIT.fullmatch(commit) is None:
        raise BlueGreenError("candidate release commit must be a full Git SHA-1")
    expected_upstream = Path(
        f"/etc/data-platform/realtime/nginx/upstreams/{color}.conf"
    )
    if not isinstance(upstream, str) or Path(upstream) != expected_upstream:
        raise BlueGreenError("candidate upstream snippet is outside the fixed directory")
    if (
        not isinstance(health, list)
        or len(health) != 2
        or len(set(health)) != 2
        or any(not _loopback_http_url(item) for item in health)
    ):
        raise BlueGreenError("candidate requires two distinct loopback health URLs")
    if (
        not isinstance(units, list)
        or not units
        or len(set(units)) != len(units)
        or any(not isinstance(item, str) or _UNIT.fullmatch(item) is None for item in units)
    ):
        raise BlueGreenError("candidate systemd unit list is invalid")
    if (
        not isinstance(roles, list)
        or not roles
        or any(
            not isinstance(item, list)
            or len(item) != 2
            or any(not isinstance(value, str) or not value for value in item)
            for item in roles
        )
    ):
        raise BlueGreenError("candidate metric identities are invalid")
    if not isinstance(owner, str) or not owner or len(owner) > 128:
        raise BlueGreenError("candidate expected owner identity is invalid")
    if (tuple(paths) if isinstance(paths, list) else ()) != PUBLIC_PATHS:
        raise BlueGreenError("candidate public WebSocket paths changed")
    if not isinstance(p99, int) or isinstance(p99, bool) or not 0 < p99 <= 10_000_000:
        raise BlueGreenError("candidate internal fit P99 limit is invalid")
    return BlueGreenCandidate(
        color=color,
        release_commit=commit,
        upstream_snippet=expected_upstream,
        health_urls=tuple(health),
        systemd_units=tuple(units),
        required_role_replicas=tuple((item[0], item[1]) for item in roles),
        expected_owner_instance_id=owner,
        public_paths=tuple(paths),
        maximum_internal_fit_p99_ns=p99,
    )


def evaluate_candidate(
    candidate: BlueGreenCandidate,
    *,
    health_documents: Sequence[Mapping[str, object]],
    active_units: set[str],
    metrics_text: str,
    owner: OwnerGuardSnapshot,
) -> None:
    if active_units != set(candidate.systemd_units):
        raise BlueGreenError("candidate systemd unit set is not fully active")
    if len(health_documents) != len(candidate.health_urls):
        raise BlueGreenError("candidate health response count is incomplete")
    replicas: set[str] = set()
    for health in health_documents:
        if (
            health.get("status") != "ready"
            or health.get("deployment_color") != candidate.color
            or health.get("release_commit") != candidate.release_commit
            or not isinstance(health.get("replica"), str)
        ):
            raise BlueGreenError("candidate gateway health identity does not match")
        replicas.add(str(health["replica"]))
    if len(replicas) != len(health_documents):
        raise BlueGreenError("candidate gateway replicas are not distinct")
    if (
        owner.source_id != "qmt"
        or owner.catalog_status != "enabled"
        or not owner.lease_valid
        or owner.active_session_id is None
        or owner.owner_instance_id != candidate.expected_owner_instance_id
    ):
        raise BlueGreenError("candidate owner guard is not the expected active owner")
    metrics = _parse_metrics(metrics_text)
    for identity in candidate.required_role_replicas:
        if metrics.get(("data_platform_realtime_role_up", *identity)) != 1.0:
            raise BlueGreenError(f"candidate telemetry is not ready for {identity}")
    fit_identities = tuple(
        identity
        for identity in candidate.required_role_replicas
        if identity[0] == "l2-worker"
    )
    if not fit_identities:
        raise BlueGreenError("candidate does not declare any L2 fit replica")
    for role, replica in fit_identities:
        value = metrics.get(
            (
                "data_platform_realtime_internal_fit_total_latency_p99_ns",
                role,
                replica,
            )
        )
        if (
            value is None
            or value <= 0
            or value > candidate.maximum_internal_fit_p99_ns
        ):
            raise BlueGreenError(
                f"candidate internal fit P99 is missing or over limit for {(role, replica)}"
            )


def _loopback_http_url(value: object) -> bool:
    if not isinstance(value, str):
        return False
    parsed = urlsplit(value)
    try:
        port = parsed.port
    except ValueError:
        return False
    return (
        parsed.scheme == "http"
        and parsed.hostname in {"127.0.0.1", "::1"}
        and parsed.path == "/healthz"
        and parsed.query == ""
        and parsed.fragment == ""
        and port is not None
    )


def _parse_metrics(text: str) -> dict[tuple[str, str, str], float]:
    parsed: dict[tuple[str, str, str], float] = {}
    for raw_line in text.splitlines():
        if not raw_line or raw_line.startswith("#"):
            continue
        match = _METRIC.fullmatch(raw_line.strip())
        if match is None:
            continue
        labels = dict(_LABEL.findall(match.group("labels") or ""))
        role = labels.get("role")
        replica = labels.get("replica")
        if role is not None and replica is not None:
            parsed[(match.group("name"), role, replica)] = float(match.group("value"))
    return parsed


__all__ = [
    "BlueGreenCandidate",
    "BlueGreenError",
    "PUBLIC_PATHS",
    "evaluate_candidate",
    "load_candidate",
]
