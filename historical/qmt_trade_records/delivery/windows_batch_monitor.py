from __future__ import annotations

import argparse
import datetime as dt
import json
import re
from pathlib import Path

from ..validation.validate_daily_run import validate_daily_run


DEFAULT_SOURCE_ROOT = Path(
    r"D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\runtime\source"
)
_ACCOUNT_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_TRADE_DATE = re.compile(r"^[0-9]{8}$")


def inspect_accounts(
    source_root: Path,
    account_ids: list[str],
    trade_date: str,
    *,
    deadline_passed: bool,
) -> dict[str, object]:
    root = Path(source_root).resolve()
    accounts = _validated_account_ids(account_ids)
    if not _TRADE_DATE.fullmatch(trade_date):
        raise ValueError("trade_date must be YYYYMMDD")

    results = [
        _inspect_account(root, account_id, trade_date, deadline_passed)
        for account_id in accounts
    ]
    counts = {
        status: sum(item["status"] == status for item in results)
        for status in ("READY", "WAITING", "FAILED")
    }
    return {
        "trade_date": trade_date,
        "source_root": str(root),
        "expected_accounts": len(accounts),
        "counts": counts,
        "accounts": results,
    }


def _inspect_account(
    source_root: Path,
    account_id: str,
    trade_date: str,
    deadline_passed: bool,
) -> dict[str, object]:
    account_root = source_root / ("account_id=" + account_id)
    completed_root = account_root / "completed" / ("trade_date=" + trade_date)
    candidates = []
    if completed_root.is_dir():
        candidates = sorted(
            path for path in completed_root.iterdir()
            if path.is_dir() and (path / "SUCCESS").is_file()
        )

    valid = []
    errors = []
    for candidate in candidates:
        try:
            report = validate_daily_run(candidate)
            if report["acceptance_smoke"]:
                raise ValueError("acceptance smoke batch is not deliverable")
            if report["account_id"] != account_id:
                raise ValueError("account_id does not match the expected account")
            if report["trade_date"] != trade_date:
                raise ValueError("trade_date does not match the expected date")
            valid.append((candidate, report))
        except Exception as exc:
            errors.append({
                "path": str(candidate),
                "error_type": type(exc).__name__,
                "error": str(exc),
            })

    if len(candidates) == 1 and len(valid) == 1:
        path, report = valid[0]
        return {
            "account_id": account_id,
            "status": "READY",
            "reason": "VALIDATED_SUCCESS",
            "run_id": report["run_id"],
            "path": str(path),
            "orders": report["orders"],
            "trades": report["trades"],
            "manifest_sha256": report["manifest_sha256"],
        }
    if candidates:
        reason = "MULTIPLE_COMPLETED_RUNS" if len(candidates) > 1 else "VALIDATION_FAILED"
        return {
            "account_id": account_id,
            "status": "FAILED",
            "reason": reason,
            "completed_candidates": len(candidates),
            "validation_errors": errors,
        }

    failed_root = account_root / "failed" / ("trade_date=" + trade_date)
    failed_runs = []
    if failed_root.is_dir():
        failed_runs = sorted(str(path) for path in failed_root.iterdir() if path.is_dir())
    if failed_runs:
        return {
            "account_id": account_id,
            "status": "FAILED",
            "reason": "COLLECTION_FAILED",
            "failed_runs": failed_runs,
        }
    if deadline_passed:
        return {
            "account_id": account_id,
            "status": "FAILED",
            "reason": "COLLECTION_TIMEOUT",
        }
    return {
        "account_id": account_id,
        "status": "WAITING",
        "reason": "NOT_COMPLETED",
    }


def _validated_account_ids(values: list[str]) -> list[str]:
    if not values:
        raise ValueError("at least one account_id is required")
    result = []
    for value in values:
        account_id = str(value).strip()
        if not _ACCOUNT_ID.fullmatch(account_id):
            raise ValueError("invalid account_id: " + account_id)
        if account_id in result:
            raise ValueError("duplicate account_id: " + account_id)
        result.append(account_id)
    return result


def _deadline_passed(now: dt.datetime, trade_date: str, deadline: str) -> bool:
    try:
        deadline_time = dt.datetime.strptime(deadline, "%H:%M").time()
    except ValueError as exc:
        raise ValueError("deadline must be HH:MM") from exc
    today = now.strftime("%Y%m%d")
    return trade_date < today or (trade_date == today and now.time() >= deadline_time)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Inspect QMT trade-record production batches for expected accounts"
    )
    parser.add_argument("--source-root", type=Path, default=DEFAULT_SOURCE_ROOT)
    parser.add_argument("--account-id", action="append", required=True)
    parser.add_argument("--trade-date", default=dt.datetime.now().strftime("%Y%m%d"))
    parser.add_argument("--deadline", default="15:35")
    args = parser.parse_args(argv)
    try:
        report = inspect_accounts(
            args.source_root,
            args.account_id,
            args.trade_date,
            deadline_passed=_deadline_passed(
                dt.datetime.now(), args.trade_date, args.deadline
            ),
        )
    except Exception as exc:
        print(json.dumps({
            "status": "MONITOR_ERROR",
            "error_type": type(exc).__name__,
            "error": str(exc),
        }, ensure_ascii=False, sort_keys=True))
        return 2
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return 1 if report["counts"]["FAILED"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
