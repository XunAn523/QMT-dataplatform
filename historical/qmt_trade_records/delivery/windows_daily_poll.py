from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import time
import uuid
from pathlib import Path

from .windows_batch_monitor import DEFAULT_SOURCE_ROOT, inspect_accounts


DEFAULT_QUEUE_ROOT = Path(
    r"D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\runtime\delivery_queue"
)
QUEUE_CONTRACT = "qmt_trade_records_delivery_queue_v1"


def poll_once(
    source_root: Path,
    queue_root: Path,
    account_ids: list[str],
    trade_date: str,
    *,
    deadline_passed: bool,
    now: dt.datetime | None = None,
) -> dict[str, object]:
    report = inspect_accounts(
        source_root,
        account_ids,
        trade_date,
        deadline_passed=deadline_passed,
    )
    queued_at = (now or dt.datetime.now().astimezone()).isoformat()
    for account in report["accounts"]:
        if account["status"] != "READY":
            continue
        queue_result = enqueue_ready(queue_root, account, trade_date, queued_at)
        account["queue_status"] = queue_result["status"]
        account["queue_path"] = queue_result["path"]
    return report


def enqueue_ready(
    queue_root: Path,
    ready: dict[str, object],
    trade_date: str,
    queued_at: str,
) -> dict[str, str]:
    if ready.get("status") != "READY":
        raise ValueError("only a READY batch can enter the delivery queue")
    account_id = str(ready["account_id"])
    run_id = str(ready["run_id"])
    item = {
        "contract": QUEUE_CONTRACT,
        "schema_version": 1,
        "account_id": account_id,
        "trade_date": trade_date,
        "run_id": run_id,
        "source_path": str(ready["path"]),
        "source_manifest_sha256": str(ready["manifest_sha256"]),
        "orders": int(ready["orders"]),
        "trades": int(ready["trades"]),
        "queued_at": queued_at,
    }
    root = Path(queue_root).resolve()
    relative = (
        Path("account_id=" + account_id) / ("trade_date=" + trade_date)
        / (run_id + ".json")
    )
    path = root / "ready" / relative
    published = root / "published" / relative
    acknowledged = root / "acknowledged" / relative
    if acknowledged.is_file():
        _assert_same_queue_item(acknowledged, item, queued_at)
        return {"status": "ALREADY_ACKNOWLEDGED", "path": str(acknowledged)}
    if published.is_file():
        _assert_same_queue_item(published, item, queued_at)
        return {"status": "ALREADY_PUBLISHED", "path": str(published)}
    if path.is_file():
        _assert_same_queue_item(path, item, queued_at)
        return {"status": "ALREADY_QUEUED", "path": str(path)}
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(".tmp." + uuid.uuid4().hex)
    temporary.write_text(
        json.dumps(item, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, path)
    return {"status": "QUEUED", "path": str(path)}


def _assert_same_queue_item(path: Path, item: dict[str, object], queued_at: str) -> None:
    existing = json.loads(path.read_text(encoding="utf-8"))
    comparable = dict(existing)
    comparable["queued_at"] = queued_at
    if comparable != item:
        raise ValueError("existing queue item does not match READY batch")


def run_polling(
    source_root: Path,
    queue_root: Path,
    account_ids: list[str],
    trade_date: str,
    deadline: dt.datetime,
    *,
    poll_seconds: float,
) -> dict[str, object]:
    previous = None
    while True:
        now = dt.datetime.now().astimezone()
        report = poll_once(
            source_root,
            queue_root,
            account_ids,
            trade_date,
            deadline_passed=now >= deadline,
            now=now,
        )
        states = tuple(
            (item["account_id"], item["status"], item.get("queue_status"))
            for item in report["accounts"]
        )
        if states != previous:
            print(_status_line(now, report), flush=True)
            previous = states
        if report["counts"]["READY"] == report["expected_accounts"]:
            return report
        if now >= deadline:
            return report
        remaining = max(0.0, (deadline - now).total_seconds())
        time.sleep(min(poll_seconds, remaining))


def _status_line(now: dt.datetime, report: dict[str, object]) -> str:
    states = ",".join(
        "{}={}".format(item["account_id"], item["status"])
        for item in report["accounts"]
    )
    return "[qmt-trade-poll][{}] {}".format(
        now.strftime("%Y-%m-%d %H:%M:%S"), states
    )


def _deadline(trade_date: str, value: str) -> dt.datetime:
    try:
        parsed = dt.datetime.strptime(trade_date + value, "%Y%m%d%H:%M")
    except ValueError as exc:
        raise ValueError("trade_date/deadline must be YYYYMMDD and HH:MM") from exc
    return parsed.astimezone()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Poll production QMT trade-record batches and enqueue READY accounts"
    )
    parser.add_argument("--source-root", type=Path, default=DEFAULT_SOURCE_ROOT)
    parser.add_argument("--queue-root", type=Path, default=DEFAULT_QUEUE_ROOT)
    parser.add_argument("--account-id", action="append", required=True)
    parser.add_argument("--trade-date", default=dt.datetime.now().strftime("%Y%m%d"))
    parser.add_argument("--deadline", default="15:35")
    parser.add_argument("--poll-seconds", type=float, default=5.0)
    args = parser.parse_args(argv)
    try:
        if args.poll_seconds <= 0:
            raise ValueError("poll-seconds must be greater than zero")
        report = run_polling(
            args.source_root,
            args.queue_root,
            args.account_id,
            args.trade_date,
            _deadline(args.trade_date, args.deadline),
            poll_seconds=args.poll_seconds,
        )
    except Exception as exc:
        print(json.dumps({
            "status": "POLL_ERROR",
            "error_type": type(exc).__name__,
            "error": str(exc),
        }, ensure_ascii=False, sort_keys=True))
        return 2
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return 1 if report["counts"]["READY"] != report["expected_accounts"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
