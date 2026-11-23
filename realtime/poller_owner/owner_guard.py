"""Read-only singleton-conflict decision model; this module never controls another process."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class OwnerGuardState(StrEnum):
    READY = "READY"
    BLOCKED_SINGLETON_CONFLICT = "BLOCKED_SINGLETON_CONFLICT"


@dataclass(frozen=True)
class OwnerObservation:
    """Read-only facts supplied by a later platform-specific observer."""

    owner_lock_present: bool
    qmt_child_pids: tuple[int, ...]
    sdk_fd_pids: tuple[int, ...]
    legacy_cgroup_present: bool
    active_account_references: tuple[str, ...]


@dataclass(frozen=True)
class OwnerGuardResult:
    state: OwnerGuardState
    start_permitted: bool
    process_should_exit: bool
    findings: tuple[str, ...]


def evaluate_owner_guard(
    observation: OwnerObservation,
    *,
    requested_account_reference: str,
) -> OwnerGuardResult:
    """Return an auditable decision only; this function has no external control side effects."""
    findings: list[str] = []
    if observation.owner_lock_present:
        findings.append("owner_lock_present")
    if observation.qmt_child_pids:
        findings.append("qmt_child_present")
    if observation.sdk_fd_pids:
        findings.append("sdk_fd_present")
    if observation.legacy_cgroup_present:
        findings.append("legacy_cgroup_present")
    if requested_account_reference in observation.active_account_references:
        findings.append("account_reference_conflict")
    if findings:
        return OwnerGuardResult(
            state=OwnerGuardState.BLOCKED_SINGLETON_CONFLICT,
            start_permitted=False,
            process_should_exit=False,
            findings=tuple(findings),
        )
    return OwnerGuardResult(
        state=OwnerGuardState.READY,
        start_permitted=True,
        process_should_exit=False,
        findings=(),
    )
