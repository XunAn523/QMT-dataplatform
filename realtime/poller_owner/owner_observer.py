"""Read-only Linux owner-conflict observation for a future controlled production start."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from realtime.poller_owner.owner_guard import OwnerObservation


class ReadOnlyPlatform(Protocol):
    """Minimal read-only filesystem view, injectable for offline tests."""

    def is_file(self, path: str) -> bool: ...

    def is_dir(self, path: str) -> bool: ...

    def read_text(self, path: str) -> str: ...

    def list_dir(self, path: str) -> tuple[str, ...]: ...

    def read_link(self, path: str) -> str: ...


class LocalReadOnlyPlatform:
    """Concrete read-only platform implementation; it never mutates paths or processes."""

    def is_file(self, path: str) -> bool:
        return Path(path).is_file()

    def is_dir(self, path: str) -> bool:
        return Path(path).is_dir()

    def read_text(self, path: str) -> str:
        return Path(path).read_text(encoding="utf-8", errors="replace")

    def list_dir(self, path: str) -> tuple[str, ...]:
        return tuple(str(candidate) for candidate in sorted(Path(path).iterdir()))

    def read_link(self, path: str) -> str:
        return str(Path(path).readlink())


@dataclass(frozen=True)
class OwnerProbeConfig:
    """Explicit, approved paths and process candidates; no whole-system process scan occurs."""

    owner_lock_path: str
    legacy_cgroup_path: str
    candidate_pids: tuple[int, ...]
    active_account_references: tuple[str, ...]
    qmt_process_markers: tuple[str, ...] = ("xtquant", "xtdata", "qmt")
    qmt_fd_markers: tuple[str, ...] = ("xtquant", "xtdata", "qmt")


def observe_owner(config: OwnerProbeConfig, platform: ReadOnlyPlatform) -> OwnerObservation:
    """Collect only configured read-only evidence for `evaluate_owner_guard`."""
    cgroup_present = platform.is_dir(config.legacy_cgroup_path)
    cgroup_pids = _read_cgroup_pids(config, platform) if cgroup_present else ()
    candidate_pids = tuple(sorted(set(config.candidate_pids) | set(cgroup_pids)))
    qmt_child_pids: list[int] = []
    sdk_fd_pids: list[int] = []
    for pid in candidate_pids:
        command = _read_process_identity(pid, platform)
        if _matches_marker(command, config.qmt_process_markers):
            qmt_child_pids.append(pid)
        if _has_sdk_fd(pid, config.qmt_fd_markers, platform):
            sdk_fd_pids.append(pid)
    return OwnerObservation(
        owner_lock_present=platform.is_file(config.owner_lock_path),
        qmt_child_pids=tuple(qmt_child_pids),
        sdk_fd_pids=tuple(sdk_fd_pids),
        legacy_cgroup_present=cgroup_present,
        active_account_references=config.active_account_references,
    )


def _read_cgroup_pids(config: OwnerProbeConfig, platform: ReadOnlyPlatform) -> tuple[int, ...]:
    path = f"{config.legacy_cgroup_path.rstrip('/')}/cgroup.procs"
    if not platform.is_file(path):
        return ()
    try:
        return tuple(sorted({int(line) for line in platform.read_text(path).splitlines() if line.strip()}))
    except (OSError, ValueError):
        return ()


def _read_process_identity(pid: int, platform: ReadOnlyPlatform) -> str:
    components: list[str] = []
    for leaf in ("comm", "cmdline"):
        try:
            components.append(platform.read_text(f"/proc/{pid}/{leaf}"))
        except OSError:
            continue
    return "\n".join(components).lower()


def _has_sdk_fd(pid: int, markers: tuple[str, ...], platform: ReadOnlyPlatform) -> bool:
    try:
        fd_paths = platform.list_dir(f"/proc/{pid}/fd")
    except OSError:
        return False
    for fd_path in fd_paths:
        try:
            target = platform.read_link(fd_path).lower()
        except OSError:
            continue
        if _matches_marker(target, markers):
            return True
    return False


def _matches_marker(value: str, markers: tuple[str, ...]) -> bool:
    return any(marker.lower() in value for marker in markers)
