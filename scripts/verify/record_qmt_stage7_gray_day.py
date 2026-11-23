"""Bind one full trading-day WS gray run to immutable Stage 7 evidence."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
from datetime import datetime, time
from pathlib import Path
from zoneinfo import ZoneInfo


SHANGHAI = ZoneInfo("Asia/Shanghai")


def _verified_json(path: Path) -> tuple[dict[str, object], str]:
    payload = path.read_bytes()
    document = json.loads(payload)
    if not isinstance(document, dict):
        raise RuntimeError("evidence JSON root must be an object")
    digest = hashlib.sha256(payload).hexdigest()
    expected = path.with_suffix(path.suffix + ".sha256").read_text(
        encoding="ascii"
    ).split()[0]
    if digest != expected:
        raise RuntimeError("runner report SHA-256 sidecar does not match")
    return document, digest


def _current_commit(expected_commit: str | None = None) -> str:
    if expected_commit is not None:
        if re.fullmatch(r"[0-9a-f]{40}", expected_commit) is None:
            raise ValueError("expected commit must be a full lowercase Git SHA-1")
        return expected_commit
    return subprocess.run(
        ["git", "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _validate_calendar(calendar_path: Path, trading_date: str) -> None:
    calendar = json.loads(calendar_path.read_text(encoding="utf-8"))
    if not isinstance(calendar, dict):
        raise RuntimeError("trading calendar root must be an object")
    day = datetime.fromisoformat(trading_date).date()
    if day.weekday() >= 5 or trading_date in calendar.get("closed_dates", []):
        raise RuntimeError("gray evidence date is not an approved trading day")
    if not (
        str(calendar.get("valid_from", ""))
        <= trading_date
        <= str(calendar.get("valid_through", ""))
    ):
        raise RuntimeError("gray evidence date is outside the approved calendar")


def _validate_full_trading_day(report: dict[str, object], trading_date: str) -> None:
    started = datetime.fromtimestamp(
        int(report["started_at_utc_ns"]) / 1_000_000_000, tz=SHANGHAI
    )
    completed = datetime.fromtimestamp(
        int(report["completed_at_utc_ns"]) / 1_000_000_000, tz=SHANGHAI
    )
    day = datetime.fromisoformat(trading_date).date()
    if started.date() != day or completed.date() != day:
        raise RuntimeError("gray runner report must start and finish on its trading date")
    if started.time() > time(9, 30) or completed.time() < time(15, 0):
        raise RuntimeError("gray runner report must cover the complete 09:30-15:00 session")


def build_gray_evidence(
    *,
    runner_report: Path,
    calendar: Path,
    trading_date: str,
    expected_commit: str | None = None,
) -> dict[str, object]:
    report, digest = _verified_json(runner_report.resolve())
    _validate_calendar(calendar, trading_date)
    _validate_full_trading_day(report, trading_date)
    commit = _current_commit(expected_commit)
    integrity = report.get("integrity")
    faults = report.get("faults")
    if not (
        report.get("acceptance")
        == "qmt-stage7-linux-multiprocess-ws-replacement"
        and report.get("passed") is True
        and report.get("sdk_invoked") is False
        and isinstance(report.get("platform"), str)
        and "linux" in str(report["platform"]).lower()
        and report.get("commit") == commit
        and isinstance(integrity, dict)
        and int(integrity.get("accepted", 0)) > 0
        and integrity.get("accepted") == integrity.get("raw")
        and isinstance(faults, dict)
        and faults
        and all(value is True for value in faults.values())
        and float(report.get("internal_fit_p99_ns", float("inf"))) <= 10_000_000
        and float(report.get("checkpoint_watermark", 0))
        >= float(report.get("raw_persisted_total", 0))
        and float(report.get("slow_consumer_resync", 0)) >= 1
    ):
        raise RuntimeError("runner report does not satisfy the gray-day gate")
    return {
        "acceptance": "qmt-stage7-gray-day-ws-replacement",
        "source_id": "qmt",
        "transport": "ws-replacement",
        "sdk_invoked": False,
        "trading_date": trading_date,
        "commit": commit,
        "passed": True,
        "runner_report_path": str(runner_report.resolve()),
        "evidence_sha256": digest,
        "measured_continuous_hours": report.get("measured_continuous_hours"),
        "internal_fit_p99_ns": report.get("internal_fit_p99_ns"),
        "integrity": integrity,
        "faults": faults,
        "environment_fingerprint": report.get("environment_fingerprint"),
        "retained_realtime_compatibility_required": True,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runner-report", type=Path, required=True)
    parser.add_argument("--calendar", type=Path, required=True)
    parser.add_argument("--trading-date", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--expected-commit")
    args = parser.parse_args()
    if args.output.exists() or args.output.with_suffix(args.output.suffix + ".sha256").exists():
        raise SystemExit("refusing to overwrite existing gray evidence")
    evidence = build_gray_evidence(
        runner_report=args.runner_report,
        calendar=args.calendar,
        trading_date=args.trading_date,
        expected_commit=args.expected_commit,
    )
    encoded = json.dumps(evidence, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    temporary = args.output.with_suffix(args.output.suffix + ".tmp")
    temporary.write_text(encoded, encoding="utf-8")
    os.replace(temporary, args.output)
    digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
    args.output.with_suffix(args.output.suffix + ".sha256").write_text(
        f"{digest}  {args.output.name}\n", encoding="ascii"
    )
    print(encoded, end="")


if __name__ == "__main__":
    main()
