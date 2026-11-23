"""Startup-time runtime resource budget parsing with hard, finite limits only."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass


class RuntimeBudgetError(ValueError):
    """A runtime limit is absent, malformed, or outside its safe finite range."""


@dataclass(frozen=True)
class RuntimeBudget:
    """No secret-bearing configuration; each value maps to a finite process/service limit."""

    poller_cpu_quota_percent: int
    poller_memory_max_bytes: int
    poller_tasks_max: int
    poller_limit_nofile: int
    poller_io_weight: int
    auxiliary_cpu_quota_percent: int
    auxiliary_memory_max_bytes: int
    auxiliary_tasks_max: int
    auxiliary_limit_nofile: int
    auxiliary_io_weight: int
    max_diagnostic_sessions: int
    max_diagnostic_outbound_messages: int
    max_status_metric_samples: int

    def __post_init__(self) -> None:
        values = tuple(self.__dict__.values())
        if any(not isinstance(value, int) or value <= 0 for value in values):
            raise RuntimeBudgetError("every resource budget must be a positive integer")
        if self.poller_cpu_quota_percent > 400 or self.auxiliary_cpu_quota_percent > 200:
            raise RuntimeBudgetError("CPU quotas exceed the approved hard ceiling")
        if self.poller_memory_max_bytes < 256 * 1024 * 1024:
            raise RuntimeBudgetError("poller memory budget is below the minimum operating floor")
        if self.auxiliary_memory_max_bytes < 128 * 1024 * 1024:
            raise RuntimeBudgetError("auxiliary memory budget is below the minimum operating floor")
        if self.poller_tasks_max > 1024 or self.auxiliary_tasks_max > 512:
            raise RuntimeBudgetError("task budget exceeds the approved hard ceiling")
        if self.poller_limit_nofile > 65_536 or self.auxiliary_limit_nofile > 16_384:
            raise RuntimeBudgetError("fd budget exceeds the approved hard ceiling")
        if self.poller_io_weight > 10_000 or self.auxiliary_io_weight > 10_000:
            raise RuntimeBudgetError("I/O weight exceeds the systemd maximum")
        if self.max_status_metric_samples > 512:
            raise RuntimeBudgetError("status metric sample budget exceeds its hard ceiling")


_KEYS = {
    "poller_cpu_quota_percent": "DATA_PLATFORM_POLLER_CPU_QUOTA_PERCENT",
    "poller_memory_max_bytes": "DATA_PLATFORM_POLLER_MEMORY_MAX_BYTES",
    "poller_tasks_max": "DATA_PLATFORM_POLLER_TASKS_MAX",
    "poller_limit_nofile": "DATA_PLATFORM_POLLER_LIMIT_NOFILE",
    "poller_io_weight": "DATA_PLATFORM_POLLER_IO_WEIGHT",
    "auxiliary_cpu_quota_percent": "DATA_PLATFORM_AUXILIARY_CPU_QUOTA_PERCENT",
    "auxiliary_memory_max_bytes": "DATA_PLATFORM_AUXILIARY_MEMORY_MAX_BYTES",
    "auxiliary_tasks_max": "DATA_PLATFORM_AUXILIARY_TASKS_MAX",
    "auxiliary_limit_nofile": "DATA_PLATFORM_AUXILIARY_LIMIT_NOFILE",
    "auxiliary_io_weight": "DATA_PLATFORM_AUXILIARY_IO_WEIGHT",
    "max_diagnostic_sessions": "DATA_PLATFORM_MAX_DIAGNOSTIC_SESSIONS",
    "max_diagnostic_outbound_messages": "DATA_PLATFORM_MAX_DIAGNOSTIC_OUTBOUND_MESSAGES",
    "max_status_metric_samples": "DATA_PLATFORM_MAX_STATUS_METRIC_SAMPLES",
}


def parse_runtime_budget(config: Mapping[str, str]) -> RuntimeBudget:
    """Parse only the explicit startup keys; missing or decimal values are rejected."""
    values: dict[str, int] = {}
    for field, key in _KEYS.items():
        raw = config.get(key)
        if raw is None or not raw.isascii() or not raw.isdecimal():
            raise RuntimeBudgetError(f"missing or invalid integer budget: {key}")
        values[field] = int(raw)
    return RuntimeBudget(**values)


def budget_environment_keys() -> tuple[str, ...]:
    """Return the deterministic key order used by the controlled environment example."""
    return tuple(_KEYS.values())
