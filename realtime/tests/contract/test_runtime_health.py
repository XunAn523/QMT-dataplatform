from __future__ import annotations

import sys
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.poller_owner.lifecycle import (  # noqa: E402
    LANES,
    OwnerLifecycle,
    OwnerLifecycleState,
    RetryPolicy,
    SubscriptionSpec,
)
from realtime.poller_owner.owner_guard import OwnerGuardResult, OwnerGuardState  # noqa: E402
from realtime.raw_realtime.registry import RawRealtimeRegistry, StaticDiagnosticAuthorizer  # noqa: E402
from realtime.runtime.health import HealthPolicy, collect_realtime_health  # noqa: E402
from realtime.runtime.alerts import RuntimeAlertPolicy, evaluate_runtime_alerts  # noqa: E402
from realtime.runtime.resource_budget import RuntimeBudgetError, parse_runtime_budget  # noqa: E402
from realtime.runtime.status import render_status_json, status_document  # noqa: E402
from shared.observability.metrics import MetricSample, MetricValidationError  # noqa: E402



def environment() -> dict[str, str]:
    return {
        "DATA_PLATFORM_POLLER_CPU_QUOTA_PERCENT": "200",
        "DATA_PLATFORM_POLLER_MEMORY_MAX_BYTES": "2147483648",
        "DATA_PLATFORM_POLLER_TASKS_MAX": "256",
        "DATA_PLATFORM_POLLER_LIMIT_NOFILE": "4096",
        "DATA_PLATFORM_POLLER_IO_WEIGHT": "200",
        "DATA_PLATFORM_AUXILIARY_CPU_QUOTA_PERCENT": "50",
        "DATA_PLATFORM_AUXILIARY_MEMORY_MAX_BYTES": "1073741824",
        "DATA_PLATFORM_AUXILIARY_TASKS_MAX": "128",
        "DATA_PLATFORM_AUXILIARY_LIMIT_NOFILE": "1024",
        "DATA_PLATFORM_AUXILIARY_IO_WEIGHT": "50",
        "DATA_PLATFORM_MAX_DIAGNOSTIC_SESSIONS": "16",
        "DATA_PLATFORM_MAX_DIAGNOSTIC_OUTBOUND_MESSAGES": "1024",
        "DATA_PLATFORM_MAX_STATUS_METRIC_SAMPLES": "128",
    }

def streaming_owner() -> OwnerLifecycle:
    owner = OwnerLifecycle(
        main_pid=4242,
        subscriptions=tuple(SubscriptionSpec(lane, f"{lane}-primary") for lane in LANES),
        retry_policy=RetryPolicy(1, 1, 1, jitter_ratio=0),
    )
    owner.start(
        OwnerGuardResult(
            state=OwnerGuardState.READY,
            start_permitted=True,
            process_should_exit=False,
            findings=(),
        )
    )
    generation = owner.snapshot().active_generation
    assert generation is not None
    owner.connection_succeeded(generation)
    for lane in LANES:
        owner.subscription_succeeded(generation, lane)
    return owner

def test_live_health_has_no_cold_dependencies():
    owner = streaming_owner()
    registry = RawRealtimeRegistry(retention_capacity_by_lane={lane: 2 for lane in LANES},
        max_sessions=2,
        authorizer=StaticDiagnosticAuthorizer(frozenset()))
    health = collect_realtime_health(owner=owner.snapshot(), registry=registry.registry_snapshot(),
        lane_freshness_seconds={lane: 1 for lane in LANES}, policy=HealthPolicy(10),
        budget=parse_runtime_budget(environment()))
    assert health.raw_realtime_ready
    assert not any('cold' in s.name for s in health.metrics)
    assert 'raw_cold' not in status_document(health)
    assert not any('cold' in a.name for a in evaluate_runtime_alerts(health, policy=RuntimeAlertPolicy(10)))
