from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import time
import subprocess
import sys
from dataclasses import asdict
from pathlib import Path

from .windows_ack_receiver import ack_root_from_environment, receive_available_acks
from ..operations.wecom import notify
from .windows_batch_monitor import DEFAULT_SOURCE_ROOT, inspect_accounts
from .windows_daily_poll import DEFAULT_QUEUE_ROOT, poll_once
from .windows_sftp_sender import (
    SftpConfig,
    config_from_environment,
    publish_item,
)


def run_cycle(
    source_root: Path,
    queue_root: Path,
    account_ids: list[str],
    trade_date: str,
    *,
    deadline_passed: bool,
    config: SftpConfig,
    remote_ack_root: str,
    now: dt.datetime | None = None,
    item_publisher=publish_item,
    ack_receiver=receive_available_acks,
) -> dict[str, object]:
    report = poll_once(
        source_root,
        queue_root,
        account_ids,
        trade_date,
        deadline_passed=deadline_passed,
        now=now,
    )
    ready_root = Path(queue_root).resolve() / "ready"
    candidates = sorted(ready_root.glob("account_id=*/trade_date=*/*.json"))
    deliveries = []
    for queue_item in candidates:
        try:
            deliveries.append(
                item_publisher(queue_root, queue_item, config)
            )
        except Exception as exc:
            deliveries.append({
                "status": "SFTP_FAILED",
                "queue_item": str(queue_item),
                "error_type": type(exc).__name__,
                "error": str(exc),
            })
    report["deliveries"] = deliveries
    try:
        report["acknowledgements"] = ack_receiver(queue_root, config, remote_ack_root)
    except Exception as exc:
        report["acknowledgements"] = {
            "status": "ACK_CONNECTION_FAILED", "error_type": type(exc).__name__, "results": [],
        }
    return report


def bounded_cycle(source_root, queue_root, account_ids, trade_date, *,
                  deadline_passed, config, remote_ack_root, timeout_seconds=180):
    """A stuck SSH operation must not prevent deadline checks or future retries."""
    request = dict(source_root=str(source_root), queue_root=str(queue_root),
                   account_ids=account_ids, trade_date=trade_date,
                   deadline_passed=deadline_passed, config=asdict(config),
                   remote_ack_root=remote_ack_root)
    # Credentials travel on a private pipe, never command arguments or disk.
    result = subprocess.run(
        [sys.executable, "-m", "historical.qmt_trade_records.delivery.windows_cycle_worker"],
        input=json.dumps(request, default=str), capture_output=True, text=True,
        encoding="utf-8", timeout=timeout_seconds,
    )
    if result.returncode:
        raise RuntimeError("delivery cycle worker failed")
    return json.loads(result.stdout)


def run_pipeline(
    source_root: Path,
    queue_root: Path,
    account_ids: list[str],
    trade_date: str,
    collection_deadline: dt.datetime,
    pipeline_deadline: dt.datetime,
    config: SftpConfig,
    remote_ack_root: str,
    *,
    poll_seconds: float,
    alert_deadline: dt.datetime | None = None,
    environ=None,
) -> dict[str, object]:
    previous = None
    while True:
        now = dt.datetime.now().astimezone()
        if now >= pipeline_deadline:
            report = inspect_accounts(source_root, account_ids, trade_date, deadline_passed=True)
            report.update(deliveries=[], acknowledgements={"status": "WINDOW_CLOSED"})
            return report
        try:
            report = bounded_cycle(
                source_root, queue_root, account_ids, trade_date,
                deadline_passed=now >= collection_deadline,
                config=config, remote_ack_root=remote_ack_root,
                timeout_seconds=max(1, min(180, (pipeline_deadline - now).total_seconds())),
            )
        except Exception as exc:
            # Disk queues survive a killed cycle. Retry without inventing success.
            report = {"trade_date": trade_date, "expected_accounts": len(account_ids),
                      "counts": {"READY": 0}, "accounts": [
                          {"account_id": account, "status": "RETRY_PENDING"} for account in account_ids],
                      "deliveries": [], "acknowledgements": {
                          "status": "CYCLE_FAILED", "error_type": type(exc).__name__}}
        now = dt.datetime.now().astimezone()
        states = tuple(
            (item["account_id"], item["status"], item.get("queue_status"))
            for item in report["accounts"]
        )
        if states != previous or report["deliveries"]:
            print(json.dumps({
                "time": now.isoformat(),
                "accounts": states,
                "deliveries": report["deliveries"],
                "acknowledgements": report["acknowledgements"],
            }, ensure_ascii=False, sort_keys=True), flush=True)
            previous = states
        if _all_acknowledged(queue_root, report) and report.get("monitor_published", True):
            return report
        if alert_deadline is not None and now >= alert_deadline:
            marker = Path(queue_root) / "notifications" / (trade_date + "_late")
            if not marker.exists() and notify(os.environ if environ is None else environ,
                    "{} 16:05尚未完成全部ACK，继续补传至18:00；请留意独立检查通知。".format(trade_date)):
                marker.parent.mkdir(parents=True, exist_ok=True)
                marker.touch()
        if now >= pipeline_deadline:
            return report
        remaining = max(0.0, (pipeline_deadline - now).total_seconds())
        time.sleep(min(poll_seconds, remaining))


def _deadline(trade_date: str, value: str) -> dt.datetime:
    try:
        return dt.datetime.strptime(
            trade_date + value, "%Y%m%d%H:%M"
        ).astimezone()
    except ValueError as exc:
        raise ValueError("trade_date/deadline must be YYYYMMDD and HH:MM") from exc


def _all_acknowledged(queue_root: Path, report: dict[str, object]) -> bool:
    root = Path(queue_root).resolve() / "acknowledged"
    if report["counts"]["READY"] != report["expected_accounts"]:
        return False
    return all(
        (
            root / ("account_id=" + str(item["account_id"]))
            / ("trade_date=" + str(report["trade_date"]))
            / (str(item["run_id"]) + ".json")
        ).is_file()
        for item in report["accounts"]
    )


def main(argv=None, *, environ=None) -> int:
    parser = argparse.ArgumentParser(
        description="Poll, validate, queue, and SFTP QMT trade-record batches"
    )
    parser.add_argument("--source-root", type=Path, default=DEFAULT_SOURCE_ROOT)
    parser.add_argument("--queue-root", type=Path, default=DEFAULT_QUEUE_ROOT)
    parser.add_argument("--account-id", action="append", required=True)
    parser.add_argument("--trade-date", default=dt.datetime.now().strftime("%Y%m%d"))
    parser.add_argument("--collection-deadline", default="15:35")
    parser.add_argument("--pipeline-deadline", default="18:00")
    parser.add_argument("--alert-deadline", default="16:05")
    parser.add_argument("--poll-seconds", type=float, default=60.0)
    args = parser.parse_args(argv)
    environment = os.environ if environ is None else environ
    try:
        if args.poll_seconds <= 0:
            raise ValueError("poll-seconds must be greater than zero")
        config = config_from_environment(environment)
        remote_ack_root = ack_root_from_environment(environment)
        notify(environment, "开始处理 {}，账户数={}；等待采集、发送及入库ACK。".format(
            args.trade_date, len(args.account_id)))
        report = run_pipeline(
            args.source_root,
            args.queue_root,
            args.account_id,
            args.trade_date,
            _deadline(args.trade_date, args.collection_deadline),
            _deadline(args.trade_date, args.pipeline_deadline),
            config,
            remote_ack_root,
            poll_seconds=args.poll_seconds,
            alert_deadline=_deadline(args.trade_date, args.alert_deadline),
            environ=environment,
        )
    except Exception as exc:
        notify(environment, "异常失败 {}，类型={}。请检查Windows交易记录日志；尚未确认全部ACK。".format(
            args.trade_date, type(exc).__name__))
        print(json.dumps({
            "status": "PIPELINE_FAILED",
            "error_type": type(exc).__name__,
            "error": str(exc),
        }, ensure_ascii=False, sort_keys=True))
        return 2
    complete = _all_acknowledged(args.queue_root, report)
    lines = []
    for item in report["accounts"]:
        receipt = (args.queue_root / "acknowledged" / ("account_id=" + str(item["account_id"]))
                   / ("trade_date=" + args.trade_date) / (str(item.get("run_id", "")) + ".json"))
        status = "ACK已确认" if item["status"] == "READY" and receipt.is_file() else "未完成/" + item["status"]
        lines.append("尾号{}：{}，委托={}，成交={}".format(
            str(item["account_id"])[-4:], status, item.get("orders", "未知"), item.get("trades", "未知")))
    notify(environment, "{} {}\n{}".format(
        "全部入库成功" if complete else "处理超时，未收到全部ACK",
        args.trade_date, "\n".join(lines)))
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return 0 if complete else 1


if __name__ == "__main__":
    raise SystemExit(main())
