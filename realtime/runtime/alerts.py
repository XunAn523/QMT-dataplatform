"""Pure low-cardinality alert evaluation for realtime health snapshots."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType

from realtime.runtime.health import RealtimeHealthSnapshot


class AlertSeverity(StrEnum):
    WARNING = "warning"
    CRITICAL = "critical"


@dataclass(frozen=True)
class RuntimeAlert:
    """A report-only alert; labels remain finite and cannot contain source payload details."""

    name: str
    severity: AlertSeverity
    labels: Mapping[str, str]

    def __post_init__(self) -> None:
        labels = {str(key): str(value) for key, value in self.labels.items()}
        if set(labels) - {"lane", "service"}:
            raise ValueError("runtime alert labels must be low-cardinality lane or service values")
        if any(not value or len(value) > 64 for value in labels.values()):
            raise ValueError("runtime alert label is empty or too long")
        object.__setattr__(self, "labels", MappingProxyType(labels))


@dataclass(frozen=True)
class RuntimeAlertPolicy:
    """Startup-bound alert threshold; evaluation only reports and never performs recovery."""

    max_lane_freshness_seconds: float

    def __post_init__(self) -> None:
        if self.max_lane_freshness_seconds <= 0:
            raise ValueError("runtime alert freshness threshold must be positive")


def evaluate_runtime_alerts(
    snapshot: RealtimeHealthSnapshot,
    *,
    policy: RuntimeAlertPolicy,
) -> tuple[RuntimeAlert, ...]:
    """Return deterministic alerts without calling owner, registry, cold writer, or systemd."""
    alerts: list[RuntimeAlert] = []
    if not snapshot.poller_owner_ready:
        alerts.append(RuntimeAlert("poller_owner_unready", AlertSeverity.CRITICAL, {"service": "poller"}))
    if not snapshot.raw_realtime_ready:
        alerts.append(RuntimeAlert("raw_realtime_unready", AlertSeverity.WARNING, {"service": "raw_realtime"}))
    if not snapshot.diagnostic_service_available:
        alerts.append(RuntimeAlert("diagnostic_service_unavailable", AlertSeverity.WARNING, {"service": "registry"}))
    for lane, freshness in sorted(snapshot.lane_freshness_seconds.items()):
        if freshness > policy.max_lane_freshness_seconds:
            alerts.append(RuntimeAlert("raw_lane_stale", AlertSeverity.WARNING, {"lane": lane}))
    return tuple(alerts)


def _metric_value(snapshot: RealtimeHealthSnapshot, name: str) -> int | float:
    for sample in snapshot.metrics:
        if sample.name == name and not sample.labels:
            return sample.value
    return 0
