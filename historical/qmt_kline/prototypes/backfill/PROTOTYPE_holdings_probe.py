#coding:gbk
"""One-shot frozen-start quality check for nine holdings. Start external monitor first."""
from __future__ import print_function

import datetime as dt
import gc
import hashlib
import importlib.util
import json
import math
import os
import shutil
import struct
import sys
import time
import uuid

REPOSITORY_ROOT = r"D:\projects\pro\data-platform"
CACHE_PATH = u"D:\\QMT\\\u5b9e\u76d8\\\u8fc5\u6295\u6781\u901f\u4ea4\u6613\u7ec8\u7aef\u777f\u667a\u878d\u79d1\u7248\\datadir"  # User-confirmed datadir, 2026-09-07.
MODE = "MONTH_CHECK"  # One symbol, daily chunks, one fixed calendar month.
MONTH_END_DATE = "20240406"
FIXED_START_DATE = "20240307"
LISTED_DATES = {"920181.BJ": "20260410", "688525.SH": "20221230",
                "920161.BJ": "20260527", "688449.SH": "20241129",
                "920189.BJ": "20260708", "688981.SH": "20200716",
                "688126.SH": "20200420", "600584.SH": "20030603",
                "300990.SZ": "20210512"}
SURVEY_DATES = ("20260904", "20250904", "20240904", "20230904",
                "20220905", "20210906", "20200907", "20150907",
                "20100906", "20050905", "20000904")
PROBE_DATES = ("20260831", "20260901", "20260902", "20260903", "20260904")
TARGET_DATE = "20230904"  # Historical mode verifies this date with QMT first.
SYMBOL = "600584.SH"
HOLDINGS = ("920181.BJ", "688525.SH", "920161.BJ", "688449.SH",
            "920189.BJ", "688981.SH", "688126.SH", "600584.SH", "300990.SZ")
# Prepared for the attended run requested by the user. Start the external
# monitor first; this flag does not detect whether the monitor is running.
EXTERNAL_MONITOR_READY = True
_RAN = False
_SEQUENCE_STARTED = None
_FIXED_CHECK_ACTIVE = False


def init(C):
    print("[backfill-probe] waiting for after_init; mode=" + MODE)


def after_init(C):
    global _RAN
    if _RAN:
        return
    _RAN = True
    try:
        print("[backfill-probe] " + run_probe(C))
    except Exception as exc:
        print("[backfill-probe] STOP " + str(exc))
        raise


def load_helpers():
    path = os.path.join(REPOSITORY_ROOT, "historical", "qmt_kline",
                        "collection", "daily_incremental_collector.py")
    spec = importlib.util.spec_from_file_location("backfill_daily_helpers", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    # Only pure resource/schema helpers are used. No DAILY lifecycle/state writes.
    return module


def validate_request(now, calendar):
    if MODE not in ("BASELINE", "SINGLE_DAY", "HOLDINGS_DAY", "HISTORICAL_DAY"):
        raise ValueError("unsupported mode")
    if MODE == "BASELINE":
        return
    if SYMBOL not in HOLDINGS or not EXTERNAL_MONITOR_READY:
        raise ValueError("holdings/monitor precondition failed")
    target = dt.datetime.strptime(TARGET_DATE, "%Y%m%d").date()
    if target >= now.date() or (MODE != "HISTORICAL_DAY" and TARGET_DATE not in calendar["trade_dates"]):
        raise ValueError("target must be an observed prior trading date")
    if _FIXED_CHECK_ACTIVE and TARGET_DATE < max(FIXED_START_DATE, LISTED_DATES[SYMBOL]):
        raise ValueError("request precedes frozen start/listing date")


def run_probe(C):
    if MODE in ("RANGE_SURVEY", "LISTING_AUDIT", "FIXED_START_CHECK", "MONTH_CHECK"):
        return run_range_survey(C)
    if MODE == "FIVE_DAYS":
        return run_five_days(C)
    helpers = load_helpers()
    root = os.path.join(REPOSITORY_ROOT, "artifacts", "historical", "qmt_kline")
    state = os.path.join(root, "runtime", "state")
    calendar = {"trade_dates": []}
    if MODE not in ("BASELINE", "HISTORICAL_DAY"):
        with open(os.path.join(state, "trading_calendar.json"), "r") as stream:
            calendar = json.load(stream)
    validate_request(dt.datetime.now(), calendar)
    cache_known = bool(CACHE_PATH and os.path.isdir(CACHE_PATH))
    if MODE != "BASELINE" and not cache_known:
        raise ValueError("set verified VIP CACHE_PATH before running")
    if struct.calcsize("P") != 8:
        raise RuntimeError("64-bit QMT Python required for this probe")
    run_id = "probe_" + uuid.uuid4().hex
    output = os.path.join(globals().get("EVIDENCE_ROOT", os.path.join(root, "evidence", "backfill_probe")), run_id)
    os.makedirs(output)
    started = time.perf_counter()
    report = {"run_id": run_id, "mode": MODE,
              "symbol": None if MODE == "HOLDINGS_DAY" else SYMBOL,
              "target_date": TARGET_DATE, "pid": os.getpid(),
              "host": os.environ.get("COMPUTERNAME"), "status": "RUNNING",
              "python_version": sys.version, "executable": sys.executable,
              "cache_path": CACHE_PATH, "cache_path_verified": cache_known,
              "holdings_id": "holdings_20260907_v1", "routes": [],
              "symbols": list(HOLDINGS) if MODE == "HOLDINGS_DAY" else [SYMBOL],
              "completed_symbols": [], "symbol_reports": [],
              "resource_summary": {}}
    # VIP and ordinary DAILY are separate QMT processes. Only VIP probes
    # share this lock; never acquire or refresh the ordinary DAILY lock.
    lock_root = os.path.join(root, "runtime", "backfill_vip_state", "locks")
    lock = os.path.join(lock_root, "qmt_heavy.lock")
    owned = False
    active_symbol = None

    def event(value):
        value["timestamp"] = dt.datetime.now().isoformat()
        value["symbol"] = active_symbol
        with open(os.path.join(output, "events.jsonl"), "a") as stream:
            stream.write(json.dumps(value, sort_keys=True) + "\n")
            stream.flush()
            os.fsync(stream.fileno())

    def check(stage):
        if MODE != "BASELINE":
            validate_request(dt.datetime.now(), calendar)
        values, errors = helpers._windows_resources()
        values.update(errors=errors, stage=stage,
                      disk_free_bytes=shutil.disk_usage(output).free,
                      cache_free_bytes=(shutil.disk_usage(CACHE_PATH).free
                                        if cache_known else None))
        event(dict(values))
        summary = report["resource_summary"]
        for field in ("current_working_set_bytes", "peak_working_set_bytes",
                      "process_handle_count"):
            if values.get(field) is not None:
                key = "max_" + field
                summary[key] = max(summary.get(key, values[field]), values[field])
        for field in ("available_memory_bytes", "disk_free_bytes", "cache_free_bytes"):
            if values.get(field) is not None:
                key = "min_" + field
                summary[key] = min(summary.get(key, values[field]), values[field])
        if stage == "baseline":
            report["baseline"] = dict(values)
            print("[backfill-probe] BASELINE " + json.dumps(values, sort_keys=True))
        helpers._enforce_resources(values)
        if cache_known and values["cache_free_bytes"] < 50 * 1024**3:
            raise RuntimeError("cache disk below 50 GiB")
        if time.perf_counter() - started > 300:
            raise RuntimeError("probe exceeded five minutes; no further calls")
        if _SEQUENCE_STARTED is not None and time.perf_counter() - _SEQUENCE_STARTED > 300:
            raise RuntimeError("five-day sequence exceeded five minutes; no further calls")
        if owned:
            owner_path = os.path.join(lock, "owner.json")
            with open(owner_path, "r") as stream:
                owner = json.load(stream)
            if owner["token"] != run_id:
                raise RuntimeError("heavy lock ownership lost")
            owner["refreshed_epoch"] = time.time()
            helpers._atomic_json(owner_path, owner)

    def call(label, operation):
        check("before_" + label)
        event({"call": label, "state": "START"})
        begin = time.perf_counter()
        result = operation()
        elapsed = time.perf_counter() - begin
        event({"call": label, "state": "RETURNED", "seconds": elapsed})
        check("after_" + label)
        if elapsed > 60:
            raise RuntimeError("call exceeded 60 seconds; no further calls")
        return result

    try:
        check("baseline")
        if MODE != "BASELINE":
            # No stale-lock stealing, no recursive lock cleanup.
            os.makedirs(lock_root, exist_ok=True)
            os.mkdir(lock)
            owned = True
            helpers._atomic_json(os.path.join(lock, "owner.json"), {
                "schema_version": 1, "name": "qmt_heavy", "token": run_id,
                "startup_id": run_id, "refreshed_epoch": time.time()})
            if MODE == "HISTORICAL_DAY":
                observed = {}
                for reference in ("000001.SH", SYMBOL):
                    raw = call("calendar_" + reference, lambda r=reference:
                        C.get_trading_dates(r, TARGET_DATE, TARGET_DATE, 1, "1d"))
                    dates = helpers._validate_calendar_api_dates(raw, TARGET_DATE, TARGET_DATE, 1)
                    observed[reference] = dates
                    report["historical_calendar"] = observed
                    event({"calendar_reference": reference, "observed_dates": dates})
                    # The per-stock K-line date list may be empty before
                    # historical data is downloaded. Keep it as evidence,
                    # not a prerequisite for requesting the missing data.
                    if reference == "000001.SH" and dates != [TARGET_DATE]:
                        raise ValueError("historical date not observed: " + reference)
            for active_symbol in report["symbols"]:
                check("before_symbol")
                symbol_started = time.perf_counter()
                print("[backfill-probe] SYMBOL_START " + active_symbol)
                symbol_output = (os.path.join(output, active_symbol)
                                 if MODE == "HOLDINGS_DAY" else output)
                if MODE == "HOLDINGS_DAY":
                    os.makedirs(symbol_output)
                route_start = len(report["routes"])
                for period, qmt_period in helpers.BASE_PERIODS:
                    call("download_" + period, lambda p=qmt_period:
                         download_history_data(active_symbol, p, TARGET_DATE, TARGET_DATE))
                for period, qmt_period, adjustment, qmt_adjustment in helpers.ROUTES:
                    label = period + "_" + adjustment
                    data = call("read_" + label, lambda p=qmt_period, a=qmt_adjustment:
                        C.get_market_data_ex([], [active_symbol], period=p,
                            start_time=TARGET_DATE, end_time=TARGET_DATE, count=-1,
                            dividend_type=a, fill_data=False, subscribe=False))
                    exports, schema, empty, missing, rows, first, last = (
                        helpers._prepare_batch(data, [active_symbol]))
                    record = dict(symbol=active_symbol, route=label, rows=rows, schema=schema,
                                  empty=empty, missing=missing, first=first, last=last)
                    if exports:
                        quality = inspect_export(exports[0], active_symbol, TARGET_DATE, period)
                        record["quality"] = quality
                        if _FIXED_CHECK_ACTIVE:
                            record["activity"] = inspect_activity(exports[0], period)
                        if not quality["pass"]:
                            event(dict(record))
                            raise ValueError("raw row quality failed: " + label)
                        filename = (os.path.join(active_symbol, label + ".csv")
                                    if MODE == "HOLDINGS_DAY" else label + ".csv")
                        path = os.path.join(output, filename)
                        exports[0].to_csv(path, index=False, encoding="utf-8")
                        digest = hashlib.sha256()
                        with open(path, "rb") as stream:
                            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                                digest.update(chunk)
                        record.update(file=filename, sha256=digest.hexdigest(),
                                      bytes=os.path.getsize(path))
                    report["routes"].append(record)
                    event(dict(record))
                    del data, exports
                    gc.collect()
                    check("released_" + label)
                symbol_report = {
                    "symbol": active_symbol, "target_date": TARGET_DATE,
                    "status": "PROBE_COMPLETE_REQUIRES_REVIEW",
                    "elapsed_seconds": time.perf_counter() - symbol_started,
                    "routes": report["routes"][route_start:]}
                helpers._atomic_json(os.path.join(symbol_output, "symbol_report.json"), symbol_report)
                report["completed_symbols"].append(active_symbol)
                report["symbol_reports"].append({
                    "symbol": active_symbol, "elapsed_seconds": symbol_report["elapsed_seconds"],
                    "rows": sum(row["rows"] for row in symbol_report["routes"])})
                helpers._atomic_json(os.path.join(output, "report.json"), report)
                print("[backfill-probe] SYMBOL_DONE {} routes=18 rows={}".format(
                    active_symbol, report["symbol_reports"][-1]["rows"]))
                del symbol_report
                gc.collect()
                check("after_symbol")
            report["status"] = "PROBE_COMPLETE_REQUIRES_REVIEW"
        else:
            report["status"] = ("BASELINE_COMPLETE" if cache_known else
                                "BASELINE_INCOMPLETE_CACHE_PATH")
    except Exception as exc:
        report.update(status="FAILED", error=str(exc), failed_symbol=active_symbol)
        raise
    finally:
        report["elapsed_seconds"] = time.perf_counter() - started
        report["pending_symbols"] = [s for s in report["symbols"]
                                     if s not in report["completed_symbols"]]
        report["total_rows"] = sum(r["rows"] for r in report["routes"])
        report["total_bytes"] = sum(r.get("bytes", 0) for r in report["routes"])
        helpers._atomic_json(os.path.join(output, "report.json"), report)
        print("[backfill-probe] REPORT " + os.path.join(output, "report.json"))
        print("[backfill-probe] STATUS " + report["status"])
        if owned:
            owner_path = os.path.join(lock, "owner.json")
            with open(owner_path, "r") as stream:
                owner = json.load(stream)
            if owner["token"] == run_id:
                os.remove(owner_path)
                os.rmdir(lock)
    return output


def run_range_survey(C):
    """Finite survey of nine holdings; retain unknowns instead of inventing bounds."""
    global MODE, SYMBOL, TARGET_DATE, _SEQUENCE_STARTED, _FIXED_CHECK_ACTIVE
    original = (MODE, SYMBOL, TARGET_DATE, _SEQUENCE_STARTED)
    previous_fixed = _FIXED_CHECK_ACTIVE
    _FIXED_CHECK_ACTIVE = MODE in ("FIXED_START_CHECK", "MONTH_CHECK")
    helpers = load_helpers()
    root = os.path.join(REPOSITORY_ROOT, "artifacts", "historical", "qmt_kline")
    output = os.path.join(root, "evidence", "backfill_probe", "range_survey_" + uuid.uuid4().hex)
    os.makedirs(output)
    tasks = [] if MODE in ("LISTING_AUDIT", "FIXED_START_CHECK", "MONTH_CHECK") else [(s, d) for s in HOLDINGS for d in SURVEY_DATES]
    summary = {"mode": MODE, "status": "RUNNING",
               "exact_boundary_proven": False, "dates": list(SURVEY_DATES),
               "symbols": list(HOLDINGS), "task_count": len(tasks),
               "completed_count": 0, "samples": [], "coverage": {}}
    started = time.perf_counter()
    _SEQUENCE_STARTED = started
    try:
        if MODE in ("LISTING_AUDIT", "FIXED_START_CHECK", "MONTH_CHECK"):
            def plan_call(label, operation):
                def check_plan():
                    values, errors = helpers._windows_resources()
                    values.update(errors=errors, disk_free_bytes=shutil.disk_usage(output).free)
                    helpers._enforce_resources(values)
                    if not EXTERNAL_MONITOR_READY or not CACHE_PATH:
                        raise ValueError("external monitor/cache required")
                    if shutil.disk_usage(CACHE_PATH).free < 50 * 1024**3:
                        raise RuntimeError("low cache disk")
                    if time.perf_counter() - started > 300:
                        raise RuntimeError("listing plan deadline exceeded")
                check_plan()
                begin = time.perf_counter()
                result = operation()
                elapsed = time.perf_counter() - begin
                summary.setdefault("planning_calls", []).append({"call": label, "seconds": elapsed})
                check_plan()
                if elapsed > 60:
                    raise RuntimeError("listing plan call exceeded 60 seconds")
                return result
            planner = {"FIXED_START_CHECK": fixed_start_tasks,
                       "MONTH_CHECK": month_tasks, "LISTING_AUDIT": listing_tasks}[MODE]
            tasks = planner(C, helpers, plan_call, summary)
            summary["task_count"] = len(tasks)
            summary["dates"] = sorted({d for s, d in tasks})
            helpers._atomic_json(os.path.join(output, "report.json"), summary)
        MODE = "HISTORICAL_DAY"
        for SYMBOL, TARGET_DATE in tasks:
            if time.perf_counter() - started > 300:
                raise RuntimeError("survey exceeded five minutes; remaining samples recorded")
            print("[backfill-probe] SURVEY_START {}/{} {} {}".format(
                summary["completed_count"] + 1, len(tasks), SYMBOL, TARGET_DATE))
            child = run_probe(C)
            with open(os.path.join(child, "report.json"), "r") as stream:
                report = json.load(stream)
            if report["status"] != "PROBE_COMPLETE_REQUIRES_REVIEW":
                raise RuntimeError("survey child incomplete")
            compact = {"symbol": SYMBOL, "date": TARGET_DATE,
                       "report_path": os.path.join(child, "report.json"),
                       "elapsed_seconds": report["elapsed_seconds"],
                       "resources": report["resource_summary"],
                       "routes": [dict({k: row[k] for k in ("route", "rows", "first", "last", "empty", "missing")},
                                       quality=row.get("quality"), activity=row.get("activity"))
                                  for row in report["routes"]]}
            summary["samples"].append(compact)
            if summary["mode"] == "MONTH_CHECK":
                summary.setdefault("daily_review", []).append(review_day(report, SYMBOL, TARGET_DATE))
            for row in report["routes"]:
                key = SYMBOL + "/" + row["route"]
                coverage = summary["coverage"].setdefault(key, {
                    "earliest_returned_sample": None, "nonempty_dates": [],
                    "empty_or_missing_dates": [], "exact_boundary_proven": False})
                if row["rows"]:
                    coverage["nonempty_dates"].append(TARGET_DATE)
                    current = coverage["earliest_returned_sample"]
                    coverage["earliest_returned_sample"] = min(current, row["first"]) if current else row["first"]
                else:
                    coverage["empty_or_missing_dates"].append(TARGET_DATE)
            summary["completed_count"] += 1
            helpers._atomic_json(os.path.join(output, "report.json"), summary)
            del report, compact
            gc.collect()
        summary["status"] = "SURVEY_COMPLETE_REQUIRES_REVIEW"
    except Exception as exc:
        summary.update(status="FAILED", failed_symbol=SYMBOL, failed_date=TARGET_DATE, error=str(exc))
        raise
    finally:
        MODE, SYMBOL, TARGET_DATE, _SEQUENCE_STARTED = original
        _FIXED_CHECK_ACTIVE = previous_fixed
        summary["elapsed_seconds"] = time.perf_counter() - started
        summary["pending_tasks"] = [{"symbol": s, "date": d}
                                    for s, d in tasks[summary["completed_count"]:]]
        helpers._atomic_json(os.path.join(output, "report.json"), summary)
        print("[backfill-probe] RANGE_SURVEY_REPORT " + os.path.join(output, "report.json"))
        print("[backfill-probe] RANGE_SURVEY_STATUS " + summary["status"])
    return output


def month_tasks(C, helpers, invoke, summary):
    start = max(FIXED_START_DATE, LISTED_DATES[SYMBOL])
    end = MONTH_END_DATE
    if start > end or end >= dt.datetime.now().strftime("%Y%m%d"):
        raise ValueError("invalid closed month window after listing")
    reference = {"SH": "000001.SH", "SZ": "399001.SZ", "BJ": "899050.BJ"}[SYMBOL[-2:]]
    raw = invoke("month_calendar", lambda:
                 C.get_trading_dates(reference, start, end, 31, "1d"))
    dates = helpers._validate_calendar_api_dates(raw, start, end, 31)
    if not dates:
        raise ValueError("no observed month trading dates")
    summary.update(fixed_start_date=FIXED_START_DATE, window_start=start, window_end=end,
                   symbols=[SYMBOL], effective_starts={SYMBOL: start},
                   observed_calendars={reference: dates}, chunk_unit="symbol_trade_date")
    return [(SYMBOL, date) for date in dates]


def review_day(report, symbol, date):
    routes = {row["route"]: row for row in report["routes"]}
    issues = []
    comparisons = []
    # Counts follow the observed VIP export convention, including the 09:30 bar.
    expected = {"1m": 241, "5m": 48, "15m": 16, "30m": 8, "1h": 4, "1d": 1}
    for period, count in expected.items():
        for adjustment in ("none", "qfq", "hfq"):
            key = period + "_" + adjustment
            row = routes.get(key, {})
            activity = row.get("activity") or {}
            if row.get("rows") != count or not (row.get("quality") or {}).get("pass") or activity.get("needs_review", True):
                issues.append(key)
            daily = (routes.get("1d_" + adjustment, {}).get("activity") or {})
            if period != "1d" and activity and daily:
                differences = {field: activity[field] - daily[field]
                               for field in ("open", "high", "low", "close", "volume", "amount")}
                comparisons.append({"route": key, "minus_daily": differences})
                if any(abs(differences[field]) > 1e-6 for field in ("open", "high", "low", "close", "volume")):
                    issues.append(key + ":daily_mismatch")
    return {"symbol": symbol, "date": date, "needs_review": bool(issues),
            "issues": issues, "comparisons": comparisons,
            "note": "Empty/short days require review; no automatic suspension inference or synthetic bars."}


def fixed_start_tasks(C, helpers, invoke, summary):
    summary["fixed_start_date"] = FIXED_START_DATE
    summary["effective_starts"] = {}
    summary["observed_calendars"] = {}
    tasks = []
    for symbol in HOLDINGS:
        start = max(FIXED_START_DATE, LISTED_DATES[symbol])
        end = (dt.datetime.strptime(start, "%Y%m%d") + dt.timedelta(days=14)).strftime("%Y%m%d")
        reference = {"SH": "000001.SH", "SZ": "399001.SZ", "BJ": "899050.BJ"}[symbol[-2:]]
        key = reference + "/" + start
        if key not in summary["observed_calendars"]:
            raw = invoke("fixed_calendar_" + key, lambda r=reference, a=start, b=end:
                         C.get_trading_dates(r, a, b, 15, "1d"))
            summary["observed_calendars"][key] = helpers._validate_calendar_api_dates(raw, start, end, 15)
        dates = summary["observed_calendars"][key][:3]
        if len(dates) != 3:
            raise ValueError("fewer than three observed starting dates: " + symbol)
        summary["effective_starts"][symbol] = start
        tasks.extend((symbol, d) for d in dates)
    return tasks


def inspect_activity(frame, period):
    fields = ("open", "high", "low", "close", "volume", "amount")
    values = {k: [float(v) for v in frame[k]] for k in fields}
    if any(not math.isfinite(v) for series in values.values() for v in series):
        raise ValueError("nonfinite OHLC/volume/amount")
    invalid = sum(h < max(o, c, l) or l > min(o, c, h) or v < 0 or a < 0
                  for o,h,l,c,v,a in zip(*(values[k] for k in fields)))
    if invalid:
        raise ValueError("invalid OHLC/volume/amount relationships")
    positive = sum(v > 0 for v in values["volume"])
    flat_zero = sum(o == h == l == c and v == 0 and a == 0
                    for o,h,l,c,v,a in zip(*(values[k] for k in fields)))
    suspicious = (period != "1d" and len(frame) > 1 and positive == 1
                  and values["volume"][-1] > 0 and flat_zero == len(frame)-1)
    return {"rows": len(frame), "positive_volume_bars": positive,
            "flat_zero_bars": flat_zero, "open": values["open"][0],
            "high": max(values["high"]), "low": min(values["low"]),
            "close": values["close"][-1], "volume": sum(values["volume"]),
            "amount": sum(values["amount"]),
            "needs_review": suspicious or (period != "1d" and positive == 0),
            "suspected_close_only_placeholder": suspicious}


def inspect_export(frame, symbol, target, period):
    indexes = [str(v) for v in frame["qmt_index"]]
    length = 8 if period == "1d" else 14
    fmt = "%Y%m%d" if period == "1d" else "%Y%m%d%H%M%S"
    invalid = 0
    for value in indexes:
        try:
            if len(value) != length or not value.isdigit() or not value.startswith(target):
                raise ValueError("index outside target date")
            dt.datetime.strptime(value, fmt)
        except ValueError:
            invalid += 1
    duplicates = len(indexes) - len(set(indexes))
    wrong_symbol = sum(str(v) != symbol for v in frame["qmt_symbol"])
    return {"duplicate_keys": duplicates, "invalid_times": invalid,
            "wrong_symbol_rows": wrong_symbol,
            "pass": not (duplicates or invalid or wrong_symbol)}


def listing_tasks(C, helpers, invoke, summary):
    """Use vendor IPO metadata as a candidate, never infer code history."""
    tasks = []
    summary["instrument_metadata"] = {}
    summary["unresolved_metadata"] = []
    for symbol in HOLDINGS:
        detail = invoke("instrument_" + symbol, lambda s=symbol: C.get_instrumentdetail(s))
        if not isinstance(detail, dict):
            raise ValueError("instrument detail is not dict: " + symbol)
        saved = {k: str(detail.get(k, "")) for k in
                 ("ExchangeID", "InstrumentID", "InstrumentName", "OpenDate", "CreateDate", "ExpireDate")}
        summary["instrument_metadata"][symbol] = saved
        date = saved["OpenDate"]
        try:
            if len(date) != 8 or not date.isdigit():
                raise ValueError("invalid IPO date")
            opened = dt.datetime.strptime(date, "%Y%m%d").date()
            if date < "19900101" or opened >= dt.datetime.now().date():
                raise ValueError("IPO date outside supported range")
        except ValueError:
            summary["unresolved_metadata"].append(symbol)
            continue
        start = (opened - dt.timedelta(days=7)).strftime("%Y%m%d")
        end = min(opened + dt.timedelta(days=14), dt.datetime.now().date() - dt.timedelta(days=1)).strftime("%Y%m%d")
        raw = invoke("listing_calendar_" + symbol, lambda a=start, b=end:
                     C.get_trading_dates("000001.SH", a, b, 22, "1d"))
        dates = helpers._validate_calendar_api_dates(raw, start, end, 22)
        chosen = [d for d in dates if d < date][-2:] + [d for d in dates if d >= date][:3]
        saved["window_dates"] = dates
        saved["sample_dates"] = chosen
        if not any(d >= date for d in chosen):
            summary["unresolved_metadata"].append(symbol)
        tasks.extend((symbol, d) for d in chosen)
    # Re-read the known interior empty date and its adjacent market dates.
    raw = invoke("smic_gap_calendar", lambda:
                 C.get_trading_dates("000001.SH", "20250901", "20250908", 8, "1d"))
    dates = helpers._validate_calendar_api_dates(raw, "20250901", "20250908", 8)
    if "20250904" not in dates:
        raise ValueError("SMIC gap date not observed")
    index = dates.index("20250904")
    tasks.extend(("688981.SH", d) for d in dates[max(0, index-1):index+2])
    return list(dict.fromkeys(tasks))


def run_five_days(C):
    """Serial bounded daily runs; each keeps its own evidence and VIP lock."""
    global MODE, TARGET_DATE, _SEQUENCE_STARTED
    original_mode, original_date = MODE, TARGET_DATE
    helpers = load_helpers()
    root = os.path.join(REPOSITORY_ROOT, "artifacts", "historical", "qmt_kline")
    with open(os.path.join(root, "runtime", "state", "trading_calendar.json"), "r") as stream:
        calendar = json.load(stream)
    if (len(PROBE_DATES) != 5 or len(set(PROBE_DATES)) != 5
            or list(PROBE_DATES) != sorted(PROBE_DATES)
            or SYMBOL != "600584.SH"):
        raise ValueError("five distinct ordered dates and 600584.SH required")
    # Validate all dates before the first download; no weekday inference.
    try:
        MODE = "SINGLE_DAY"
        for TARGET_DATE in PROBE_DATES:
            validate_request(dt.datetime.now(), calendar)
    finally:
        MODE, TARGET_DATE = original_mode, original_date
    output = os.path.join(root, "evidence", "backfill_probe", "five_days_" + uuid.uuid4().hex)
    os.makedirs(output)
    summary = {"mode": "FIVE_DAYS", "symbol": SYMBOL, "dates": list(PROBE_DATES),
               "status": "RUNNING", "completed_dates": [], "runs": []}
    started = time.perf_counter()
    _SEQUENCE_STARTED = started
    try:
        MODE = "SINGLE_DAY"
        for TARGET_DATE in PROBE_DATES:
            if time.perf_counter() - started > 300:
                raise RuntimeError("five-day sequence exceeded five minutes")
            print("[backfill-probe] DAY_START " + TARGET_DATE)
            child = run_probe(C)
            with open(os.path.join(child, "report.json"), "r") as stream:
                report = json.load(stream)
            if report["status"] != "PROBE_COMPLETE_REQUIRES_REVIEW":
                raise RuntimeError("child probe incomplete")
            summary["runs"].append({"date": TARGET_DATE, "report_path": os.path.join(child, "report.json"),
                                    "report": report})
            summary["completed_dates"].append(TARGET_DATE)
            helpers._atomic_json(os.path.join(output, "report.json"), summary)
            gc.collect()
            print("[backfill-probe] DAY_DONE {} rows={}".format(TARGET_DATE, report["total_rows"]))
        summary["status"] = "PROBE_COMPLETE_REQUIRES_REVIEW"
    except Exception as exc:
        summary.update(status="FAILED", failed_date=TARGET_DATE, error=str(exc))
        raise
    finally:
        MODE, TARGET_DATE = original_mode, original_date
        _SEQUENCE_STARTED = None
        summary["elapsed_seconds"] = time.perf_counter() - started
        summary["pending_dates"] = [d for d in PROBE_DATES if d not in summary["completed_dates"]]
        summary["total_rows"] = sum(r["report"]["total_rows"] for r in summary["runs"])
        helpers._atomic_json(os.path.join(output, "report.json"), summary)
        print("[backfill-probe] FIVE_DAYS_REPORT " + os.path.join(output, "report.json"))
        print("[backfill-probe] FIVE_DAYS_STATUS " + summary["status"])
    return output
