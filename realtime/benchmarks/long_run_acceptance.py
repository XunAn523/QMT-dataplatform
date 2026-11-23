"""Repeatable SDK-free long-run code, capacity, latency, and fault acceptance."""

from __future__ import annotations

import gc
import hashlib
import importlib.metadata
import json
import os
import platform
import subprocess
import sys
from datetime import date
from pathlib import Path
from threading import active_count
from time import monotonic, time_ns

from realtime.benchmarks.live_fit_latency import run_live_fit_latency
from realtime.benchmarks.fault_injection import run_fault_injection_acceptance
from realtime.benchmarks.legacy_realtime_compatibility import (
    run_legacy_realtime_compatibility,
)
from realtime.benchmarks.live_ws_capacity_fault import (
    run_live_ws_capacity_fault_acceptance,
)


def _open_fd_count() -> int | None:
    try:
        return len(tuple(os.scandir("/proc/self/fd")))
    except OSError:
        return None


def _rss_bytes() -> int | None:
    try:
        values = Path("/proc/self/statm").read_text(encoding="ascii").split()
        return int(values[1]) * int(os.sysconf("SC_PAGE_SIZE"))
    except (OSError, ValueError, IndexError, AttributeError):
        pass
    try:
        import resource

        value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return int(value if sys.platform == "darwin" else value * 1024)
    except ImportError:
        return None


def _resources() -> dict[str, int | float | None]:
    return {
        "rss_bytes": _rss_bytes(),
        "open_fd_count": _open_fd_count(),
        "thread_count": active_count(),
        "gc_tracked_objects": len(gc.get_objects()),
        "process_cpu_seconds": __import__("time").process_time(),
    }


def _resource_plateau(
    samples: list[dict[str, int | float | None]],
) -> dict[str, object]:
    if len(samples) < 12:
        return {
            "passed": False,
            "reason": "at least 12 continuous resource samples are required",
            "samples": len(samples),
        }
    duration = float(samples[-1]["elapsed_seconds"] or 0) - float(
        samples[0]["elapsed_seconds"] or 0
    )
    if duration < 3_600:
        return {
            "passed": False,
            "reason": "resource plateau requires at least one wall-clock hour",
            "samples": len(samples),
            "duration_seconds": duration,
        }
    window = samples[len(samples) // 2 :]
    limits = {
        "rss_bytes": (64 * 1024 * 1024, 0.10),
        "open_fd_count": (8, 0.05),
        "thread_count": (4, 0.05),
        "gc_tracked_objects": (10_000, 0.20),
    }
    growth: dict[str, object] = {}
    passed = True
    for name, (absolute_limit, relative_limit) in limits.items():
        values = [int(item[name]) for item in window if item.get(name) is not None]
        if not values:
            growth[name] = {"passed": False, "reason": "metric unavailable"}
            passed = False
            continue
        allowed = max(absolute_limit, int(values[0] * relative_limit))
        delta = values[-1] - values[0]
        item_passed = delta <= allowed
        passed = passed and item_passed
        growth[name] = {
            "passed": item_passed,
            "first": values[0],
            "last": values[-1],
            "max": max(values),
            "growth": delta,
            "allowed_growth": allowed,
        }
    return {
        "passed": passed,
        "reason": None if passed else "one or more resources did not plateau",
        "samples": len(samples),
        "duration_seconds": duration,
        "evaluation_window": "last_half",
        "metrics": growth,
    }


def _validated_gray_days(
    root: Path | None, *, expected_commit: str | None = None
) -> tuple[str, ...]:
    if root is None or not root.is_dir():
        return ()
    dates: set[str] = set()
    for path in root.glob("*.json"):
        try:
            payload = path.read_bytes()
            document = json.loads(payload)
            sidecar_digest = path.with_suffix(path.suffix + ".sha256").read_text(
                encoding="ascii"
            ).split()[0]
            runner_path_value = document.get("runner_report_path")
            runner_path = (
                Path(runner_path_value)
                if isinstance(runner_path_value, str)
                else Path()
            )
            runner_payload = runner_path.read_bytes()
            runner = json.loads(runner_payload)
            runner_sidecar_digest = runner_path.with_suffix(
                runner_path.suffix + ".sha256"
            ).read_text(encoding="ascii").split()[0]
        except (OSError, UnicodeDecodeError, json.JSONDecodeError, IndexError):
            continue
        trading_date = document.get("trading_date") if isinstance(document, dict) else None
        try:
            parsed_date = date.fromisoformat(trading_date) if isinstance(trading_date, str) else None
        except ValueError:
            parsed_date = None
        if (
            isinstance(document, dict)
            and document.get("acceptance")
            == "qmt-stage7-gray-day-ws-replacement"
            and document.get("source_id") == "qmt"
            and document.get("transport") == "ws-replacement"
            and document.get("passed") is True
            and document.get("sdk_invoked") is False
            and isinstance(document.get("trading_date"), str)
            and isinstance(document.get("commit"), str)
            and len(document["commit"]) >= 7
            and (expected_commit is None or document["commit"] == expected_commit)
            and parsed_date is not None
            and isinstance(document.get("evidence_sha256"), str)
            and hashlib.sha256(payload).hexdigest() == sidecar_digest
            and isinstance(runner, dict)
            and runner.get("acceptance")
            == "qmt-stage7-linux-multiprocess-ws-replacement"
            and runner.get("passed") is True
            and runner.get("sdk_invoked") is False
            and runner.get("commit") == document.get("commit")
            and hashlib.sha256(runner_payload).hexdigest() == runner_sidecar_digest
            and document.get("evidence_sha256") == runner_sidecar_digest
        ):
            dates.add(parsed_date.isoformat())
    return tuple(sorted(dates))


def _validated_multiprocess_evidence(
    path: Path | None, *, expected_commit: str | None = None
) -> dict[str, object]:
    if path is None or not path.is_file():
        return {"passed": False, "reason": "Linux multi-process evidence is missing"}
    try:
        payload = path.read_bytes()
        document = json.loads(payload)
        sidecar = path.with_suffix(path.suffix + ".sha256").read_text(
            encoding="ascii"
        )
        expected_sha = sidecar.split()[0]
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, IndexError):
        return {"passed": False, "reason": "multi-process evidence cannot be verified"}
    actual_sha = hashlib.sha256(payload).hexdigest()
    plateau = document.get("resources", {}).get("plateau", {}) if isinstance(document, dict) else {}
    if expected_commit is not None:
        current_commit = expected_commit
    else:
        try:
            repository_root = Path(__file__).resolve().parents[2]
            current_commit = subprocess.run(
                [
                    "git",
                    "-c",
                    f"safe.directory={repository_root.as_posix()}",
                    "-C",
                    str(repository_root),
                    "rev-parse",
                    "HEAD",
                ],
                check=True,
                capture_output=True,
                text=True,
            ).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            current_commit = ""
    passed = bool(
        isinstance(document, dict)
        and expected_sha == actual_sha
        and document.get("acceptance")
        == "qmt-stage7-linux-multiprocess-ws-replacement"
        and document.get("passed") is True
        and document.get("sdk_invoked") is False
        and isinstance(document.get("platform"), str)
        and "linux" in document["platform"].lower()
        and float(document.get("measured_continuous_hours", 0)) >= 24
        and document.get("commit") == current_commit
        and isinstance(plateau, dict)
        and plateau.get("passed") is True
    )
    return {
        "passed": passed,
        "reason": None if passed else "multi-process evidence gate failed",
        "sha256": actual_sha,
        "path": str(path),
        "commit": document.get("commit") if isinstance(document, dict) else None,
        "measured_continuous_hours": (
            document.get("measured_continuous_hours", 0)
            if isinstance(document, dict)
            else 0
        ),
    }


def run_long_run_acceptance(
    *,
    planned_peak_pairs: int = 200,
    capacity_multiplier: int = 2,
    latency_samples: int = 2_000,
    soak_hours: float = 0.0,
    gray_evidence_dir: Path | None = None,
    multiprocess_evidence_path: Path | None = None,
    expected_commit: str | None = None,
) -> dict[str, object]:
    """Run code gates; wall-clock evidence remains explicit and cannot be accelerated."""
    if planned_peak_pairs < 16 or planned_peak_pairs > 4_000:
        raise ValueError("planned_peak_pairs must be within 16..4000")
    if capacity_multiplier < 2 or capacity_multiplier > 10:
        raise ValueError("capacity_multiplier must be within 2..10")
    if soak_hours < 0:
        raise ValueError("soak_hours cannot be negative")
    capacity_pairs = planned_peak_pairs * capacity_multiplier
    gc.collect()
    before = _resources()
    soak_started = monotonic()
    resource_samples: list[dict[str, int | float | None]] = [
        {"elapsed_seconds": 0.0, "observed_at_utc_ns": time_ns(), **before}
    ]
    next_resource_sample = soak_started + 60.0
    cycles = 0
    internal: dict[str, object]
    capacity: dict[str, object]
    while True:
        internal = run_live_fit_latency(
            samples=latency_samples, warmup=min(100, latency_samples)
        )
        capacity = run_live_ws_capacity_fault_acceptance(pairs=capacity_pairs)
        cycles += 1
        now = monotonic()
        if now >= next_resource_sample:
            resource_samples.append(
                {
                    "elapsed_seconds": now - soak_started,
                    "observed_at_utc_ns": time_ns(),
                    **_resources(),
                }
            )
            resource_samples[:] = resource_samples[-2_048:]
            next_resource_sample = now + 60.0
        if soak_hours <= 0 or monotonic() - soak_started >= soak_hours * 3_600:
            break
    elapsed_hours = (monotonic() - soak_started) / 3_600 if soak_hours > 0 else 0.0
    after = _resources()
    resource_samples.append(
        {
            "elapsed_seconds": monotonic() - soak_started,
            "observed_at_utc_ns": time_ns(),
            **after,
        }
    )
    fault_matrix = run_fault_injection_acceptance(capacity)
    fault_pass = all(bool(item["passed"]) for item in fault_matrix.values())
    compatibility = run_legacy_realtime_compatibility()
    plateau = _resource_plateau(resource_samples)
    code_pass = bool(
        internal["pass"]
        and capacity["pass"]
        and fault_pass
        and compatibility["passed"]
    )
    multiprocess = _validated_multiprocess_evidence(
        multiprocess_evidence_path, expected_commit=expected_commit
    )
    expected_commit = (
        str(multiprocess["commit"]) if multiprocess.get("passed") else None
    )
    gray_dates = _validated_gray_days(
        gray_evidence_dir, expected_commit=expected_commit
    )
    wall_clock_pass = (
        bool(multiprocess["passed"])
        and len(gray_dates) >= 5
    )
    try:
        pyzmq_version = importlib.metadata.version("pyzmq")
    except importlib.metadata.PackageNotFoundError:
        pyzmq_version = "unavailable"
    return {
        "acceptance": "qmt-ws-replacement-long-run-capacity-fault",
        "generated_at_utc_ns": time_ns(),
        "sdk_invoked": False,
        "environment": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "implementation": platform.python_implementation(),
            "pyzmq": pyzmq_version,
        },
        "load": {
            "planned_peak_pairs": planned_peak_pairs,
            "capacity_multiplier": capacity_multiplier,
            "executed_pairs": capacity_pairs,
            "executed_callbacks": capacity_pairs * 4,
            "soak_cycles": cycles,
            "feeds": ["l1_tick", "l2_quote", "l2_order", "l2_transaction"],
            "atomic_ws_batch_test": "realtime/tests/providers/test_ws_test_source.py",
            "snapshot_delta_disorder_gap_tests": "realtime/tests/runtime/test_live_stages.py",
        },
        "internal_fit": internal,
        "capacity_fault": capacity,
        "fault_matrix": fault_matrix,
        "retained_realtime_compatibility": compatibility,
        "resources": {
            "sample_interval_seconds": 60,
            "before": before,
            "after": after,
            "time_series": resource_samples,
            "plateau": plateau,
        },
        "wall_clock_gates": {
            "required_continuous_hours": 24,
            "requested_continuous_hours": soak_hours,
            "measured_continuous_hours": (
                float(multiprocess.get("measured_continuous_hours", 0))
                if multiprocess.get("passed")
                else elapsed_hours
            ),
            "required_gray_trading_days": 5,
            "validated_gray_trading_dates": list(gray_dates),
            "passed": wall_clock_pass,
            "linux_multiprocess_evidence": multiprocess,
        },
        "code_acceptance_passed": code_pass,
        "step8_eligible": code_pass and wall_clock_pass,
    }


__all__ = ["run_long_run_acceptance"]
