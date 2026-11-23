"""Bounded low-cardinality metrics and alert evaluation for split realtime roles."""

from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping

from realtime.runtime.ipc import IpcTopicSnapshot
from shared.observability.metrics import MetricSample


class DataPlaneObservabilityError(ValueError):
    """An observation is incomplete, unbounded, or unsafe to publish."""


@dataclass(frozen=True)
class ProcessObservation:
    role: str
    rss_bytes: int
    cpu_seconds: float
    open_fd_count: int
    failure_total: int
    active_ws_connections: int = 0

    def __post_init__(self) -> None:
        if (
            not self.role
            or self.rss_bytes < 0
            or self.cpu_seconds < 0
            or self.open_fd_count < 0
            or self.failure_total < 0
            or self.active_ws_connections < 0
        ):
            raise DataPlaneObservabilityError("process observation is invalid")


@dataclass(frozen=True)
class DataPlaneHealthSnapshot:
    ready: bool
    metrics: tuple[MetricSample, ...]


@dataclass(frozen=True)
class DataPlaneAlertPolicy:
    max_ipc_utilization: float = 0.8
    min_disk_free_ratio: float = 0.2
    max_rss_bytes: int = 2 * 1024 * 1024 * 1024
    max_open_fd_count: int = 8_192

    def __post_init__(self) -> None:
        if (
            not 0 < self.max_ipc_utilization < 1
            or not 0 < self.min_disk_free_ratio < 1
            or self.max_rss_bytes <= 0
            or self.max_open_fd_count <= 0
        ):
            raise DataPlaneObservabilityError("data-plane alert policy is invalid")


@dataclass(frozen=True)
class DataPlaneAlert:
    name: str
    severity: str
    service: str


def collect_data_plane_health(
    *,
    process: ProcessObservation,
    ipc_topics: tuple[IpcTopicSnapshot, ...],
    disk_roots: Mapping[str, Path],
) -> DataPlaneHealthSnapshot:
    if any(not name or len(name) > 32 for name in disk_roots):
        raise DataPlaneObservabilityError("disk metric area is invalid")
    metrics = [
        MetricSample("realtime_role_ready", 1, {"service": process.role}),
        MetricSample("realtime_process_rss_bytes", process.rss_bytes, {"service": process.role}),
        MetricSample("realtime_process_cpu_seconds", process.cpu_seconds, {"service": process.role}),
        MetricSample("realtime_process_open_fds", process.open_fd_count, {"service": process.role}),
        MetricSample("realtime_process_failure_total", process.failure_total, {"service": process.role}),
        MetricSample(
            "realtime_ws_active_connections",
            process.active_ws_connections,
            {"service": process.role},
        ),
    ]
    for topic in sorted(ipc_topics, key=lambda item: item.topic):
        metrics.extend(
            (
                MetricSample(
                    "realtime_ipc_pending_messages",
                    topic.pending_messages,
                    {"service": topic.topic},
                ),
                MetricSample(
                    "realtime_ipc_capacity_messages",
                    topic.capacity,
                    {"service": topic.topic},
                ),
                MetricSample(
                    "realtime_ipc_utilization_ratio",
                    topic.pending_messages / topic.capacity,
                    {"service": topic.topic},
                ),
            )
        )
    for area, root in sorted(disk_roots.items()):
        try:
            usage = shutil.disk_usage(root)
        except OSError as error:
            raise DataPlaneObservabilityError("disk usage cannot be observed") from error
        metrics.extend(
            (
                MetricSample("realtime_disk_free_bytes", usage.free, {"service": area}),
                MetricSample(
                    "realtime_disk_free_ratio",
                    usage.free / usage.total,
                    {"service": area},
                ),
            )
        )
    return DataPlaneHealthSnapshot(ready=process.failure_total == 0, metrics=tuple(metrics))


def evaluate_data_plane_alerts(
    snapshot: DataPlaneHealthSnapshot, *, policy: DataPlaneAlertPolicy
) -> tuple[DataPlaneAlert, ...]:
    alerts: list[DataPlaneAlert] = []
    for metric in snapshot.metrics:
        service = metric.labels.get("service", "unknown")
        if metric.name == "realtime_ipc_utilization_ratio" and metric.value >= policy.max_ipc_utilization:
            alerts.append(DataPlaneAlert("ipc_capacity_high", "critical", service))
        elif metric.name == "realtime_disk_free_ratio" and metric.value <= policy.min_disk_free_ratio:
            alerts.append(DataPlaneAlert("disk_free_low", "critical", service))
        elif metric.name == "realtime_process_rss_bytes" and metric.value >= policy.max_rss_bytes:
            alerts.append(DataPlaneAlert("process_rss_high", "warning", service))
        elif metric.name == "realtime_process_open_fds" and metric.value >= policy.max_open_fd_count:
            alerts.append(DataPlaneAlert("process_fd_high", "warning", service))
        elif metric.name == "realtime_process_failure_total" and metric.value > 0:
            alerts.append(DataPlaneAlert("worker_failure", "critical", service))
    return tuple(alerts)


def render_prometheus(snapshot: DataPlaneHealthSnapshot) -> str:
    return "\n".join(sample.to_prometheus_line() for sample in snapshot.metrics) + "\n"


__all__ = [
    "DataPlaneAlert",
    "DataPlaneAlertPolicy",
    "DataPlaneHealthSnapshot",
    "DataPlaneObservabilityError",
    "ProcessObservation",
    "collect_data_plane_health",
    "evaluate_data_plane_alerts",
    "render_prometheus",
]
