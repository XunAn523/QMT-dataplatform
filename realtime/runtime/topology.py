"""Immutable QMT process roles and one-way durable IPC topology."""

from __future__ import annotations

from enum import StrEnum

from realtime.runtime.ipc import IpcError, IpcTopicConfig


class RealtimeRole(StrEnum):
    QMT_SOURCE = "qmt-source"
    RAW_WORKER = "raw-worker"
    ARCHIVE_WORKER = "archive-worker"
    L2_WORKER = "l2-worker"
    BAR_WORKER = "bar-worker"
    CHECKPOINT_WORKER = "checkpoint-worker"
    WS_GATEWAY = "ws-gateway"
    LEGACY_GATEWAY = "legacy-gateway"
    FITTED_GATEWAY = "fitted-gateway"
    COMPAT_WRITER = "compat-writer"
    METRICS_WORKER = "metrics-worker"


QMT_IPC_TOPICS = (
    IpcTopicConfig(
        "source-facts",
        writer_role=RealtimeRole.QMT_SOURCE,
        consumer_roles=(RealtimeRole.RAW_WORKER,),
        capacity=16_384,
    ),
    IpcTopicConfig(
        "derive-facts",
        writer_role=RealtimeRole.RAW_WORKER,
        consumer_roles=(
            RealtimeRole.L2_WORKER,
            RealtimeRole.BAR_WORKER,
            RealtimeRole.CHECKPOINT_WORKER,
        ),
        capacity=65_536,
    ),
    IpcTopicConfig(
        "public-raw",
        writer_role=RealtimeRole.RAW_WORKER,
        consumer_roles=(
            RealtimeRole.WS_GATEWAY,
            RealtimeRole.LEGACY_GATEWAY,
            RealtimeRole.FITTED_GATEWAY,
            RealtimeRole.COMPAT_WRITER,
        ),
        capacity=65_536,
    ),
    IpcTopicConfig(
        "public-l2",
        writer_role=RealtimeRole.L2_WORKER,
        consumer_roles=(
            RealtimeRole.WS_GATEWAY,
            RealtimeRole.LEGACY_GATEWAY,
            RealtimeRole.FITTED_GATEWAY,
            RealtimeRole.COMPAT_WRITER,
        ),
        capacity=32_768,
    ),
    IpcTopicConfig(
        "public-bars",
        writer_role=RealtimeRole.BAR_WORKER,
        consumer_roles=(RealtimeRole.WS_GATEWAY, RealtimeRole.LEGACY_GATEWAY),
        capacity=32_768,
    ),
    IpcTopicConfig(
        "l2-completions",
        writer_role=RealtimeRole.L2_WORKER,
        consumer_roles=(RealtimeRole.ARCHIVE_WORKER,),
        capacity=65_536,
    ),
    IpcTopicConfig(
        "bar-completions",
        writer_role=RealtimeRole.BAR_WORKER,
        consumer_roles=(RealtimeRole.ARCHIVE_WORKER,),
        capacity=65_536,
    ),
)


def validate_qmt_topology(
    topics: tuple[IpcTopicConfig, ...] = QMT_IPC_TOPICS,
) -> None:
    expected_roles = set(RealtimeRole) - {RealtimeRole.METRICS_WORKER}
    actual_roles = {
        role
        for topic in topics
        for role in (topic.writer_role, *topic.consumer_roles)
    }
    if RealtimeRole.ARCHIVE_WORKER not in expected_roles:
        raise IpcError("archive role definition is missing")
    if actual_roles != expected_roles:
        raise IpcError("QMT IPC topology roles are incomplete or unexpected")
    edges = {
        (str(topic.writer_role), str(consumer))
        for topic in topics
        for consumer in topic.consumer_roles
    }
    allowed = {
        (RealtimeRole.QMT_SOURCE, RealtimeRole.RAW_WORKER),
        (RealtimeRole.RAW_WORKER, RealtimeRole.L2_WORKER),
        (RealtimeRole.RAW_WORKER, RealtimeRole.BAR_WORKER),
        (RealtimeRole.RAW_WORKER, RealtimeRole.CHECKPOINT_WORKER),
        (RealtimeRole.RAW_WORKER, RealtimeRole.WS_GATEWAY),
        (RealtimeRole.RAW_WORKER, RealtimeRole.LEGACY_GATEWAY),
        (RealtimeRole.RAW_WORKER, RealtimeRole.FITTED_GATEWAY),
        (RealtimeRole.RAW_WORKER, RealtimeRole.COMPAT_WRITER),
        (RealtimeRole.L2_WORKER, RealtimeRole.WS_GATEWAY),
        (RealtimeRole.L2_WORKER, RealtimeRole.LEGACY_GATEWAY),
        (RealtimeRole.L2_WORKER, RealtimeRole.FITTED_GATEWAY),
        (RealtimeRole.L2_WORKER, RealtimeRole.COMPAT_WRITER),
        (RealtimeRole.BAR_WORKER, RealtimeRole.WS_GATEWAY),
        (RealtimeRole.BAR_WORKER, RealtimeRole.LEGACY_GATEWAY),
        (RealtimeRole.L2_WORKER, RealtimeRole.ARCHIVE_WORKER),
        (RealtimeRole.BAR_WORKER, RealtimeRole.ARCHIVE_WORKER),
    }
    if edges != {(str(left), str(right)) for left, right in allowed}:
        raise IpcError("QMT IPC topology is not the approved one-way graph")
    if any(topic.capacity <= 0 or topic.capacity > 65_536 for topic in topics):
        raise IpcError("QMT IPC topic capacity is outside the approved hard bound")
    if any(
        topic.writer_role
        in {
            RealtimeRole.WS_GATEWAY,
            RealtimeRole.LEGACY_GATEWAY,
            RealtimeRole.FITTED_GATEWAY,
            RealtimeRole.COMPAT_WRITER,
        }
        or RealtimeRole.QMT_SOURCE in topic.consumer_roles
        for topic in topics
    ):
        raise IpcError("QMT topology permits a forbidden upstream control edge")


validate_qmt_topology()


__all__ = ["QMT_IPC_TOPICS", "RealtimeRole", "validate_qmt_topology"]
