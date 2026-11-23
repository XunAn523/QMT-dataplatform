"""Plan or apply conservative retention for terminal QMT DAILY runs."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Mapping, TextIO

from ..contracts.common import read_json
from .automation_observability import AutomationReporter, safe_report


BIG_FILE_DAYS = 3
SMALL_EVIDENCE_DAYS = 7


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _age_days(value: str, clock: datetime) -> float:
    observed = datetime.fromisoformat(value)
    if observed.tzinfo is None:
        observed = observed.replace(tzinfo=timezone.utc)
    return (clock - observed.astimezone(clock.tzinfo)).total_seconds() / 86400.0


def _exact_run_directory(path_value: object, expected_parent: Path,
                         run_id: str) -> Path:
    path = Path(str(path_value))
    if not path.is_absolute() or path.name != run_id:
        raise ValueError("unsafe retention path for run " + run_id)
    expected_absolute = os.path.normcase(os.path.abspath(expected_parent))
    supplied_absolute = os.path.normcase(os.path.abspath(path.parent))
    if supplied_absolute != expected_absolute:
        raise ValueError("retention path is outside approved parent: " + str(path))
    if not path.exists():
        return path
    expected = expected_parent.resolve(strict=True)
    resolved_parent = path.parent.resolve(strict=True)
    if resolved_parent != expected:
        raise ValueError("retention path is outside approved parent: " + str(path))
    if path.exists() and (path.is_symlink()
                          or getattr(path, "is_junction", lambda: False)()):
        raise ValueError("retention target cannot be a link: " + str(path))
    return path


def _verified_directory(path: Path, filename: str, expected_hash: object) -> bool:
    if not path.exists():
        return False
    if not path.is_dir() or not isinstance(expected_hash, str):
        raise ValueError("terminal identity is incomplete: " + str(path))
    identity = path / filename
    if (not identity.is_file() or identity.is_symlink()
            or _sha256(identity) != expected_hash):
        raise ValueError("terminal identity hash mismatch: " + str(path))
    return True


def plan_retention(
    platform: str,
    queue: Mapping[str, object],
    *,
    source_root: Path | None = None,
    delivery_root: Path,
    ack_root: Path,
    clock: datetime,
) -> list[dict[str, str]]:
    actions: list[dict[str, str]] = []
    runs = queue.get("runs", {})
    if not isinstance(runs, Mapping):
        raise ValueError("queue runs must be an object")
    for run_id, value in runs.items():
        if not isinstance(run_id, str) or not isinstance(value, Mapping):
            continue
        terminal = "DELIVERY_CONFIRMED" if platform == "windows" else "ACK_PUBLISHED"
        if value.get("status") != terminal:
            continue
        timestamp = value.get("delivery_confirmed_at") or value.get("updated_at")
        if not isinstance(timestamp, str):
            continue
        age = _age_days(timestamp, clock)
        manifest_hash = value.get("delivery_manifest_sha256") or value.get(
            "manifest_sha256")
        if age >= BIG_FILE_DAYS:
            if platform == "windows":
                if source_root is None:
                    raise ValueError("source_root is required on Windows")
                trade_date = str(value.get("target_trade_date", ""))
                source_parent = (Path(source_root) / "completed" /
                                 ("trade_date=" + trade_date))
                source = _exact_run_directory(
                    value.get("source_run_dir"), source_parent, run_id)
                if _verified_directory(
                        source, "manifest.json", value.get("source_manifest_sha256")):
                    actions.append({"kind": "DELETE_SOURCE", "path": str(source),
                                    "run_id": run_id,
                                    "identity_file": "manifest.json",
                                    "identity_sha256": str(
                                        value.get("source_manifest_sha256"))})
                ready_parent = Path(delivery_root) / "ready"
            else:
                ready_parent = Path(delivery_root)
            delivery = _exact_run_directory(
                value.get("delivery_dir"), ready_parent, run_id)
            if _verified_directory(delivery, "manifest.json", manifest_hash):
                actions.append({"kind": "DELETE_DELIVERY", "path": str(delivery),
                                "run_id": run_id,
                                "identity_file": "manifest.json",
                                "identity_sha256": str(manifest_hash)})
        if platform == "windows" and age >= SMALL_EVIDENCE_DAYS:
            ack = _exact_run_directory(
                value.get("ack_dir", Path(ack_root) / run_id), Path(ack_root), run_id)
            if _verified_directory(ack, "ack.json", value.get("ack_sha256")):
                actions.append({"kind": "DELETE_ACK", "path": str(ack),
                                "run_id": run_id, "identity_file": "ack.json",
                                "identity_sha256": str(value.get("ack_sha256"))})
    return actions


def plan_log_retention(log_root: Path | None, clock: datetime) -> list[dict[str, str]]:
    if log_root is None or not log_root.exists():
        return []
    root = Path(log_root).resolve(strict=True)
    actions = []
    threshold = clock.timestamp() - timedelta(days=SMALL_EVIDENCE_DAYS).total_seconds()
    for path in root.iterdir():
        if (path.is_file() and not path.is_symlink()
                and re.fullmatch(r"pipeline-\d{8}\.log", path.name)
                and path.stat().st_mtime <= threshold):
            actions.append({"kind": "DELETE_LOG", "path": str(path)})
    return actions


def plan_failed_qmt_retention(
    ledger: Mapping[str, object], source_root: Path, clock: datetime,
) -> list[dict[str, str]]:
    actions = []
    tasks = ledger.get("tasks", {})
    if not isinstance(tasks, Mapping):
        raise ValueError("QMT ledger tasks must be an object")
    for trade_date, task in tasks.items():
        if not isinstance(task, Mapping):
            continue
        attempts = task.get("attempts", [])
        if not isinstance(attempts, list):
            continue
        for attempt in attempts:
            if not isinstance(attempt, Mapping) or attempt.get("status") != "failed":
                continue
            run_id = attempt.get("run_id")
            completed_at = attempt.get("completed_at")
            failed_path = attempt.get("failed_path")
            if not all(isinstance(item, str)
                       for item in (run_id, completed_at, failed_path)):
                continue
            if _age_days(completed_at, clock) < BIG_FILE_DAYS:
                continue
            parent = Path(source_root) / "failed" / ("trade_date=" + str(trade_date))
            target = _exact_run_directory(failed_path, parent, run_id)
            if (target.is_dir()
                    and any(path.is_file() and path.suffix.lower() in {
                        ".csv", ".parquet"} for path in target.rglob("*"))):
                actions.append({"kind": "PURGE_FAILED_LARGE_FILES",
                                "path": str(target), "run_id": run_id})
    return actions


def apply_retention(actions: list[Mapping[str, str]]) -> list[dict[str, object]]:
    results = []
    for action in actions:
        target = Path(action["path"])
        if action["kind"] == "PURGE_FAILED_LARGE_FILES" and target.is_dir():
            descendants = list(target.rglob("*"))
            if any(path.is_symlink()
                   or getattr(path, "is_junction", lambda: False)()
                   for path in descendants):
                raise ValueError("failed artifact contains a link: " + str(target))
            for path in descendants:
                if path.is_file() and path.suffix.lower() in {".csv", ".parquet"}:
                    path.unlink()
            remaining = sum(
                1 for path in target.rglob("*")
                if path.is_file() and path.suffix.lower() in {".csv", ".parquet"}
            )
            results.append({**dict(action), "remaining_large_files": remaining})
            continue
        elif action["kind"] == "DELETE_LOG" and target.is_file():
            target.unlink()
        elif target.exists():
            _verified_directory(
                target, action["identity_file"], action["identity_sha256"])
            shutil.rmtree(target)
        results.append({**dict(action), "target_removed": not target.exists()})
    return results


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="QMT DAILY retention planner")
    parser.add_argument("--platform", choices=("windows", "linux"), required=True)
    parser.add_argument("--queue-file", type=Path, required=True)
    parser.add_argument("--source-root", type=Path)
    parser.add_argument("--qmt-ledger-file", type=Path)
    parser.add_argument("--delivery-root", type=Path, required=True)
    parser.add_argument("--ack-root", type=Path, required=True)
    parser.add_argument("--log-root", type=Path)
    parser.add_argument("--apply", action="store_true")
    return parser


def main(argv=None, *, stdout: TextIO | None = None,
         stderr: TextIO | None = None, clock: datetime | None = None,
         environ: Mapping[str, str] | None = None) -> int:
    stdout = sys.stdout if stdout is None else stdout
    stderr = sys.stderr if stderr is None else stderr
    environ = os.environ if environ is None else environ
    reporter = AutomationReporter.from_environment("RETENTION", environ)
    try:
        args = build_parser().parse_args(argv)
        observed = clock or datetime.now().astimezone()
        actions = plan_retention(
            args.platform, read_json(args.queue_file), source_root=args.source_root,
            delivery_root=args.delivery_root, ack_root=args.ack_root, clock=observed,
        )
        actions.extend(plan_log_retention(args.log_root, observed))
        if args.platform == "windows" and args.qmt_ledger_file is not None:
            if args.source_root is None:
                raise ValueError("source_root is required with qmt_ledger_file")
            actions.extend(plan_failed_qmt_retention(
                read_json(args.qmt_ledger_file), args.source_root, observed))
        applied = apply_retention(actions) if args.apply else []
        result = {
            "status": "PASS", "mode": "APPLY" if args.apply else "DRY_RUN",
            "big_file_days": BIG_FILE_DAYS,
            "small_evidence_days": SMALL_EVIDENCE_DAYS,
            "actions": actions, "apply_results": applied,
        }
        safe_report(reporter, {
            "event": "STAGE_COMPLETE", "stage": "RETENTION",
            "status": "PASS" if actions else "NO_RETENTION_ACTION",
            "action_count": len(actions),
        }, stderr)
        stdout.write(json.dumps(result, ensure_ascii=False, sort_keys=True) + "\n")
        return 0
    except Exception as exc:
        safe_report(reporter, {
            "event": "STAGE_FAILED", "stage": "RETENTION",
            "error_type": type(exc).__name__, "error": str(exc),
        }, stderr)
        stderr.write(json.dumps({"status": "FAIL",
                                 "error_type": type(exc).__name__,
                                 "error": str(exc)}, sort_keys=True) + "\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
