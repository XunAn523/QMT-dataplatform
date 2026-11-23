"""Read-only realtime health and low-cardinality metrics from immutable snapshots."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from shared.observability.metrics import MetricSample

from realtime.poller_owner.lifecycle import LANES, LifecycleSnapshot, OwnerLifecycleState, SubscriptionState
from realtime.raw_realtime.registry import RegistrySnapshot
from realtime.runtime.resource_budget import RuntimeBudget


class RuntimeHealthError(ValueError):
    """Snapshot inputs do not contain bounded evidence for all four lanes."""


@dataclass(frozen=True)
class HealthPolicy:
    """Startup-bound freshness threshold; no automatic runtime expansion is permitted."""

    max_lane_freshness_seconds: float

    def __post_init__(self) -> None:
        if self.max_lane_freshness_seconds <= 0:
            raise RuntimeHealthError("maximum lane freshness must be positive")


@dataclass(frozen=True)
class RealtimeHealthSnapshot:
    """Sanitized status evidence; it intentionally carries no payload, path, query, or token."""

    poller_mainpid: int
    poller_state: OwnerLifecycleState
    active_generation: int | None
    poller_owner_ready: bool
    raw_realtime_ready: bool
    diagnostic_service_available: bool
    lane_freshness_seconds: Mapping[str, float]
    metrics: tuple[MetricSample, ...]


def collect_realtime_health(
    *,
    owner: LifecycleSnapshot,
    registry: RegistrySnapshot,
    lane_freshness_seconds: Mapping[str, float],
    policy: HealthPolicy,
    budget: RuntimeBudget,
    poller_unexpected_restart_total: int = 0,
) -> RealtimeHealthSnapshot:
    """Create a finite read-only report without calls into owner, registry, or cold control planes."""
    if poller_unexpected_restart_total < 0:
        raise RuntimeHealthError("unexpected restart count must not be negative")
    if set(lane_freshness_seconds) != set(LANES):
        raise RuntimeHealthError("freshness evidence must contain exactly the four raw lanes")
    freshness = {lane: float(lane_freshness_seconds[lane]) for lane in LANES}
    if any(value < 0 for value in freshness.values()):
        raise RuntimeHealthError("lane freshness must not be negative")
    active_subscriptions = (
        len(owner.subscription_ledger) == len(LANES)
        and all(entry.state is SubscriptionState.ACTIVE for entry in owner.subscription_ledger)
        and owner.active_generation is not None
    )
    poller_owner_ready = owner.state is OwnerLifecycleState.STREAMING and active_subscriptions
    raw_realtime_ready = poller_owner_ready and all(
        value <= policy.max_lane_freshness_seconds for value in freshness.values()
    )
    metrics = _metrics(
        owner=owner,
        registry=registry,
        freshness=freshness,
        poller_owner_ready=poller_owner_ready,
        raw_realtime_ready=raw_realtime_ready,
        poller_unexpected_restart_total=poller_unexpected_restart_total,
    )
    if len(metrics) > budget.max_status_metric_samples:
        raise RuntimeHealthError("health metric output exceeds the configured fixed sample budget")
    return RealtimeHealthSnapshot(
        poller_mainpid=owner.main_pid,
        poller_state=owner.state,
        active_generation=owner.active_generation,
        poller_owner_ready=poller_owner_ready,
        raw_realtime_ready=raw_realtime_ready,
        diagnostic_service_available=registry.diagnostic_service_available,
        lane_freshness_seconds=MappingProxyType(freshness),
        metrics=tuple(metrics),
    )


def _metrics(
    *,
    owner: LifecycleSnapshot,
    registry: RegistrySnapshot,
    freshness: Mapping[str, float],
    poller_owner_ready: bool,
    raw_realtime_ready: bool,
    poller_unexpected_restart_total: int,
) -> list[MetricSample]:
    samples = [
        MetricSample("poller_owner_ready", int(poller_owner_ready)),
        MetricSample("poller_state", 1, {"state": owner.state.value}),
        MetricSample("poller_mainpid", owner.main_pid),
        MetricSample("poller_unexpected_restart_total", poller_unexpected_restart_total),
        MetricSample("qmt_session_generation", owner.active_generation or 0),
        MetricSample("raw_realtime_ready", int(raw_realtime_ready)),
        MetricSample("raw_realtime_diagnostic_service_available", int(registry.diagnostic_service_available)),
        MetricSample("raw_callback_total", owner.replay_batches_delivered),
        MetricSample("raw_frame_total", registry.accepted_frame_total),
        MetricSample("raw_gap_total", registry.accepted_gap_total, {"service": "raw_realtime"}),
    ]
    for lane in LANES:
        lane_snapshot = registry.lanes[lane]
        samples.extend(
            (
                MetricSample("raw_lane_freshness_seconds", freshness[lane], {"lane": lane}),
                MetricSample("raw_realtime_retention_depth", lane_snapshot.retained_count, {"lane": lane}),
                MetricSample("raw_realtime_retention_evicted_total", lane_snapshot.evicted_total, {"lane": lane}),
            )
        )
    return samples
