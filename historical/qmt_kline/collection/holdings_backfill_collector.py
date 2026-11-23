#coding:gbk
"""Finite VIP collection with durable per-day checkpoints. Python 3.6 compatible."""
from __future__ import print_function
import datetime as dt
import hashlib
import importlib.util
import json
import os
import shutil
import time

PACKAGE_ROOT = os.path.join(os.path.expanduser("~"), "Desktop", "qmt-backfill-holdings")
TASK_ID = "holdings_20260907_20240307_20260904_v1"
END_DATE = "20260904"
_RAN = False


def load_probe():
    path = os.path.join(PACKAGE_ROOT, "historical", "qmt_kline", "prototypes", "backfill", "PROTOTYPE_holdings_probe.py")
    spec = importlib.util.spec_from_file_location("holdings_day_engine", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def digest_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read(path):
    with open(path, "r", encoding="utf-8") as stream:
        return json.load(stream)


def make_plan(C, probe):
    helpers = probe.load_helpers()
    calendars = {}
    for market, reference in (("SH", "000001.SH"), ("SZ", "399001.SZ"), ("BJ", "899050.BJ")):
        values, errors = helpers._windows_resources()
        values.update(errors=errors, disk_free_bytes=shutil.disk_usage(probe.REPOSITORY_ROOT).free)
        helpers._enforce_resources(values)
        started = time.perf_counter()
        raw = C.get_trading_dates(reference, probe.FIXED_START_DATE, END_DATE, 1000, "1d")
        if time.perf_counter() - started > 60:
            raise RuntimeError("calendar call exceeded 60 seconds")
        dates = helpers._validate_calendar_api_dates(raw, probe.FIXED_START_DATE, END_DATE, 1000)
        if not dates or dates[0] != probe.FIXED_START_DATE or dates[-1] != END_DATE:
            raise ValueError("calendar does not cover frozen bounds: " + market)
        calendars[market] = dates
    tasks = sorted((day, symbol) for symbol in probe.HOLDINGS for day in calendars[symbol[-2:]]
                   if day >= max(probe.FIXED_START_DATE, probe.LISTED_DATES[symbol]))
    return {"task_id": TASK_ID, "start_date": probe.FIXED_START_DATE, "end_date": END_DATE,
            "listed_dates": probe.LISTED_DATES, "symbols": list(probe.HOLDINGS),
            "calendars": calendars, "tasks": [{"date": d, "symbol": s} for d, s in tasks]}


def classify(report, probe):
    rows = report["routes"]
    if len(rows) != 18 or report["status"] != "PROBE_COMPLETE_REQUIRES_REVIEW":
        raise ValueError("incomplete source report")
    if all(r["rows"] == 0 for r in rows):
        symbol, day = report["symbol"], report["target_date"]
        known = ((symbol == "600584.SH" and "20240320" <= day <= "20240326") or
                 (symbol == "688981.SH" and "20250901" <= day <= "20250908"))
        return "CONFIRMED_SUSPENSION" if known else "EMPTY_REQUIRES_REVIEW"
    review = probe.review_day(report, report["symbol"], report["target_date"])
    return "QUALITY_REQUIRES_REVIEW" if review["needs_review"] else "COLLECTED"


def verify_checkpoint(record, shared_cache=None):
    path = record["report_path"]
    if digest_file(path) != record["report_sha256"]:
        raise ValueError("checkpoint report changed")
    report = read(path)
    if (report["symbol"], report["target_date"]) != (record["symbol"], record["date"]):
        raise ValueError("checkpoint identity changed")
    if report.get('source_format'):
        from . import backfill_shared_source as shared
        shared.verify(path, report, shared_cache)
        return
    for row in report["routes"]:
        if row.get("file") and digest_file(os.path.join(os.path.dirname(path), row["file"])) != row["sha256"]:
            raise ValueError("checkpoint CSV changed")


def collect(C, probe, state_root, downloader):
    helpers = probe.load_helpers()
    os.makedirs(os.path.join(state_root, "tasks"), exist_ok=True)
    plan_path = os.path.join(state_root, "plan.json")
    if not os.path.exists(plan_path):
        helpers._atomic_json(plan_path, make_plan(C, probe))
        helpers._atomic_json(plan_path + ".seal", {"sha256": digest_file(plan_path)})
    if read(plan_path + ".seal")["sha256"] != digest_file(plan_path):
        raise ValueError("frozen plan seal changed")
    plan = read(plan_path)
    if (plan["task_id"] != TASK_ID or plan["start_date"] != probe.FIXED_START_DATE or
            plan["end_date"] != END_DATE or plan["listed_dates"] != probe.LISTED_DATES or
            plan["symbols"] != list(probe.HOLDINGS)):
        raise ValueError("frozen task identity changed")
    expected = sorted((d, s) for s in probe.HOLDINGS for d in plan["calendars"][s[-2:]]
                      if d >= max(probe.FIXED_START_DATE, probe.LISTED_DATES[s]))
    if [(t["date"], t["symbol"]) for t in plan["tasks"]] != expected:
        raise ValueError("frozen task list changed")
    summary = {"task_id": TASK_ID, "plan_sha256": digest_file(plan_path), "status": "RUNNING",
               "task_count": len(plan["tasks"]), "completed_count": 0, "counts": {}}
    status_path = os.path.join(state_root, "status.json")
    helpers._atomic_json(status_path, summary)
    probe.MODE = "HISTORICAL_DAY"
    probe._FIXED_CHECK_ACTIVE = True
    probe._SEQUENCE_STARTED = None  # A bounded call/day, not a five-minute full-task limit.
    probe.download_history_data = downloader
    try:
        for task in plan["tasks"]:
            key = task["date"] + "_" + task["symbol"]
            marker = os.path.join(state_root, "tasks", key + ".json")
            if os.path.exists(os.path.join(state_root, "STOP")):
                summary["status"] = "PAUSED"
                break
            if os.path.exists(marker):
                record = read(marker)
                verify_checkpoint(record)
                if record["status"] != classify(read(record["report_path"]), probe):
                    raise ValueError("checkpoint classification changed")
            else:
                probe.SYMBOL, probe.TARGET_DATE = task["symbol"], task["date"]
                output = probe.run_probe(C)
                report_path = os.path.join(output, "report.json")
                report = read(report_path)
                record = dict(task, status=classify(report, probe), report_path=report_path,
                              report_sha256=digest_file(report_path))
                if record['status'] == 'CONFIRMED_SUSPENSION':
                    record['evidence_url'] = ('https://static.cninfo.com.cn/finalpage/2024-03-27/1219411656.PDF'
                        if task['symbol'] == '600584.SH' else
                        'https://www1.hkexnews.hk/listedco/listconews/sehk/2025/0908/2025090801072_c.pdf')
                helpers._atomic_json(marker, record)
            status = record["status"]
            summary["counts"][status] = summary["counts"].get(status, 0) + 1
            summary["completed_count"] += 1
            summary["last_task"] = key
            helpers._atomic_json(status_path, summary)
            print("[holdings-backfill] {}/{} {} {}".format(summary["completed_count"], summary["task_count"], key, status))
        else:
            summary["status"] = "COLLECTION_FINISHED"
    except Exception as exc:
        summary.update(status="STOPPED_ERROR", error=str(exc))
        raise
    finally:
        helpers._atomic_json(status_path, summary)
        print("[holdings-backfill] STATUS " + summary["status"])
        print("[holdings-backfill] REPORT " + status_path)
    return summary


def init(C):
    print("[holdings-backfill] waiting for after_init; fixed 20240307..20260904")


def after_init(C):
    global _RAN
    if _RAN:
        return
    _RAN = True
    probe = load_probe()
    state = os.path.join(probe.REPOSITORY_ROOT, "artifacts", "historical", "qmt_kline", "runtime", "backfill_holdings", TASK_ID)
    os.makedirs(state, exist_ok=True)
    import msvcrt
    # OS-released lock survives process crashes without manual lock deletion.
    with open(os.path.join(state, "collector.lock"), "a+b") as lock:
        lock.write(b"0")
        lock.flush()
        lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        try:
            collect(C, probe, state, download_history_data)
        finally:
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
