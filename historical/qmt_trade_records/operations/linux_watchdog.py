"""Independent, read-only completeness check; notification state is separate."""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
from zoneinfo import ZoneInfo

from ..importer.linux_import_worker import connect_postgresql, _validate_sealed_ack
from .wecom import ENV_KEY, notify


def inspect_day(incoming, ack_root, account_ids, trade_date, connection):
    health_path = incoming / "_monitor" / (trade_date + ".json")
    health = {}
    try:
        value = json.loads(health_path.read_text(encoding="utf-8"))
        if value.get("contract") == "qmt_trade_records_windows_health_v1" and value.get("trade_date") == trade_date:
            health = {item["account_id"]: item for item in value["accounts"]}
    except (OSError, ValueError, KeyError, TypeError):
        pass
    rows = connection.execute(
        "SELECT account_id, run_id, manifest_sha256, order_rows, trade_rows FROM qmt_trade_records.import_runs "
        "WHERE trade_date=%s AND status='IMPORTED'",
        (dt.datetime.strptime(trade_date, "%Y%m%d").date(),),
    ).fetchall()
    results = []
    for account in account_ids:
        observed = health.get(account, {})
        imported = [row for row in rows if row[0] == account]
        state = "COMPLETE"
        if not imported:
            received = list((incoming / ("account_id=" + account) / ("trade_date=" + trade_date)).glob("*/SUCCESS"))
            if received:
                state = "IMPORT_MISSING"
            elif observed.get("status") == "READY":
                state = "UPLOAD_MISSING"
            elif observed:
                state = "COLLECTION_MISSING_OR_FAILED"
            else:
                state = "WINDOWS_REPORT_AND_DELIVERY_MISSING"
        elif len(imported) != 1:
            state = "MULTIPLE_IMPORT_RUNS"
        else:
            _, run, digest, orders, trades = imported[0]
            try:
                ack = _validate_sealed_ack(ack_root / ("account_id=" + account)
                                            / ("trade_date=" + trade_date) / (run + ".json"))
                expected = dict(account_id=account, trade_date=trade_date, run_id=run,
                                manifest_sha256=digest, orders=orders, trades=trades)
                if any(ack.get(key) != val for key, val in expected.items()):
                    raise ValueError("ACK identity mismatch")
            except (OSError, ValueError, TypeError):
                state = "SERVER_ACK_MISSING_OR_INVALID"
            if state == "COMPLETE" and not (
                observed.get("run_id") == run and observed.get("ack_confirmed") is True
                and observed.get("orders") == orders and observed.get("trades") == trades
            ):
                state = "WINDOWS_ACK_UNCONFIRMED"
        results.append({"account_id": account, "state": state})
    return results


def report_changes(results, state_path, environ, trade_date):
    fingerprint = hashlib.sha256(json.dumps(results, sort_keys=True).encode()).hexdigest()
    previous = {}
    if state_path.exists():
        previous = json.loads(state_path.read_text())
    if previous.get("fingerprint") == fingerprint:
        return
    complete = all(item["state"] == "COMPLETE" for item in results)
    labels = {"IMPORT_MISSING": "已送达，缺入库", "UPLOAD_MISSING": "已采集，缺送达",
              "COLLECTION_MISSING_OR_FAILED": "缺采集或采集失败",
              "WINDOWS_REPORT_AND_DELIVERY_MISSING": "缺Windows报告及文件，检查电脑、QMT及任务",
              "MULTIPLE_IMPORT_RUNS": "同日存在多个入库批次",
              "SERVER_ACK_MISSING_OR_INVALID": "数据库已入库，服务端ACK缺失或损坏",
              "WINDOWS_ACK_UNCONFIRMED": "数据库已入库，Windows ACK尚未确认",
              "COMPLETE": "完整"}
    if not complete or previous.get("alerted"):
        message = "独立检查 {}：{}\n{}".format(trade_date,
            "已恢复完整" if complete else "发现未完成环节",
            "\n".join("尾号{}：{}".format(item["account_id"][-4:], labels.get(item["state"], item["state"])) for item in results))
        if not notify(environ, message):
            raise RuntimeError("watchdog notification failed; will retry next timer")
    state_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = state_path.with_suffix(".tmp")
    temporary.write_text(json.dumps({"fingerprint": fingerprint, "alerted": not complete}))
    os.replace(temporary, state_path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    now = dt.datetime.now(ZoneInfo("Asia/Shanghai"))
    if not args.dry_run and (now.weekday() >= 5 or not ("16:05" <= now.strftime("%H:%M") <= "18:10")):
        return
    environ = dict(os.environ)
    credential_dir = environ.get("CREDENTIALS_DIRECTORY")
    if credential_dir:
        environ[ENV_KEY] = (Path(credential_dir) / "wecom_webhook").read_text().strip()
    date = now.strftime("%Y%m%d")
    incoming = Path(environ["QMT_TRADE_RECORDS_INCOMING_ROOT"])
    accounts = environ["QMT_TRADE_RECORDS_ACCOUNT_IDS"].split(",")
    try:
        with connect_postgresql(environ["QMT_TRADE_RECORDS_POSTGRES_DSN"]) as connection:
            results = inspect_day(incoming, Path(environ["QMT_TRADE_RECORDS_ACK_ROOT"]), accounts, date, connection)
    except Exception as exc:
        results = [{"account_id": "----", "state": "CHECK_FAILED_" + type(exc).__name__}]
    print(json.dumps(results), flush=True)
    if not args.dry_run:
        report_changes(results, incoming / "_monitor" / (date + "_watchdog.json"), environ, date)


if __name__ == "__main__":
    main()
