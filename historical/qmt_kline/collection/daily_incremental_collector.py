#coding:gbk
"""Production DAILY QMT built-in Python collector. Source must stay ASCII."""
from __future__ import print_function

import ctypes
import datetime as dt
import gc
import hashlib
import io
import itertools
import json
import math
import numbers
import os
import re
import shutil
import time
import traceback
import uuid

import pandas as pd

TASK_KIND = "DAILY"
SCHEMA_VERSION = 1
SECTOR_NAMES = (u"\u6caa\u6df1A\u80a1", u"\u4eac\u5e02A\u80a1")
BASE_PERIODS = (("1m", "1m"), ("5m", "5m"), ("1d", "1d"))
ROUTE_PERIODS = (("1m", "1m"), ("5m", "5m"), ("15m", "15m"),
                 ("30m", "30m"), ("1h", "1h"), ("1d", "1d"))
ADJUSTMENTS = (("none", "none"), ("qfq", "front"), ("hfq", "back"))
ROUTES = tuple((p, qp, a, qa) for p, qp in ROUTE_PERIODS
               for a, qa in ADJUSTMENTS)
READ_BATCH_SIZE = 10
MAX_ATTEMPTS = 2
RETRY_DELAY_SECONDS = 1.0
MIN_ROUTE_SYMBOL_COVERAGE = 0.90
ACCEPTANCE_SMOKE = False
ACCEPTANCE_TARGET_TRADE_DATE = "20260828"
ACCEPTANCE_SYMBOLS = ("688449.SH",)
COLLECTION_START_TRADE_DATE = "20260829"
CALENDAR_START_DATE = "20260829"
CALENDAR_REFERENCES = (("SH", "000001.SH"), ("SZ", "399001.SZ"),
                       ("BJ", "899050.BJ"))
OUTPUT_ROOT = r"D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\source"
STATE_ROOT = r"D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\state"
TRADING_CALENDAR_PATH = os.path.join(STATE_ROOT, "trading_calendar.json")
# Legacy path identity retained for disposable acceptance tools only.
# The first-version collector does not create, read, or apply symbol exceptions.
SYMBOL_EXCEPTION_ROOT = os.path.join(STATE_ROOT, "symbol_exceptions")
LEDGER_PATH = os.path.join(STATE_ROOT, "ledger.json")
HEARTBEAT_PATH = os.path.join(STATE_ROOT, "heartbeat.json")
LOCK_ROOT = os.path.join(STATE_ROOT, "locks")
DAILY_LOCK_NAME = "daily"
HEAVY_LOCK_NAME = "qmt_heavy"
LOCK_LEASE_SECONDS = 15 * 60
DOWNLOAD_PROGRESS_EVERY_SYMBOLS = 100
READ_PROGRESS_EVERY_BATCHES = 25
RESOURCE_PROGRESS_EVERY_BATCHES = 100
PROCESS_HANDLE_POLICY = "OBSERVE_ONLY"
MAX_READ_FALLBACK_BATCHES_PER_ROUTE = 1
ATOMIC_REPLACE_MAX_ATTEMPTS = 20
ATOMIC_REPLACE_RETRY_SECONDS = 0.25
STOP_THRESHOLDS = {
    "qmt_unresponsive_seconds": 120,
    "min_available_memory_bytes": 4 * 1024**3,
    "max_current_working_set_bytes": 6 * 1024**3,
    "max_peak_working_set_bytes": 8 * 1024**3,
    "min_disk_free_bytes": 50 * 1024**3,
    "max_consecutive_final_failures": 3,
    "max_batch_seconds": 60,
    "max_task_seconds": 8 * 60 * 60,
    "stop_on_resource_sampling_error": True,
    "stop_on_evidence_write_error": True,
}

_STARTUP_ID = None
_COLLECTING = False
_CURRENT = {}
_LOCKS = []
_CALLS = None
_RESOURCES = None
_RUN_STARTED = None
_RESOURCE_SUMMARY = None
_CALENDAR_UPDATING = False


def init(C):
    global _STARTUP_ID
    _STARTUP_ID = _new_id("startup")
    _ensure_dirs()
    _recover_ledger()
    now = _local_now()
    calendar_first = _next_calendar_check(now)
    daily_first = _next_daily_check(now)
    C.schedule_run(calendar_timer_callback, calendar_first, 0,
                   None, "qmt_daily_calendar_refresh")
    C.schedule_run(daily_timer_callback, daily_first, 0,
                   None, "qmt_daily_collection")
    C.schedule_run(heartbeat_schedule_callback, now + dt.timedelta(minutes=5),
                   -1, dt.timedelta(minutes=5), "qmt_daily_heartbeat")
    _write_heartbeat("idle")
    _log("INFO", "START", "task=DAILY startup_id={} calendar_next_check={} "
         "collection_next_check={} read_batch_size={} route_count=18 "
         "current_working_set_limit={} peak_working_set_limit={}".format(
         _STARTUP_ID, calendar_first, daily_first, READ_BATCH_SIZE,
         STOP_THRESHOLDS["max_current_working_set_bytes"],
         STOP_THRESHOLDS["max_peak_working_set_bytes"]))


def after_init(C):
    if ACCEPTANCE_SMOKE:
        _log("INFO", "ACCEPTANCE_SMOKE", "state=START target={} symbols={}".
             format(ACCEPTANCE_TARGET_TRADE_DATE, list(ACCEPTANCE_SYMBOLS)))
        run_due_once(C)
        return None
    now = _local_now()
    today = now.strftime("%Y%m%d")
    if os.path.isfile(TRADING_CALENDAR_PATH):
        decision = _calendar_readiness(_load_ledger(), today)
        if decision["target"] is not None and decision["target"] < today:
            _log("INFO", "STARTUP_CATCHUP", "target={} state=START".format(
                decision["target"]))
            return run_due_once(C, now)
    if _calendar_update_due(now):
        return _refresh_calendar_and_maybe_collect(C, now)
    _log("INFO", "CALENDAR_UPDATE", "state=WAIT window_start=15:20")
    return None


def handlebar(C):
    return None


def stop(C):
    _release_all_locks()


def calendar_timer_callback(C):
    try:
        return calendar_schedule_callback(C)
    finally:
        next_check = _next_calendar_check(_local_now())
        C.schedule_run(calendar_timer_callback, next_check, 0,
                       None, "qmt_daily_calendar_refresh")
        _log("INFO", "SCHEDULE", "kind=calendar next_check={}".format(next_check))


def daily_timer_callback(C):
    try:
        return daily_schedule_callback(C)
    finally:
        # QMT repeat intervals can drift after synchronous collection. Re-arm
        # once at a strictly future wall-clock slot, including across midnight.
        next_check = _next_daily_check(
            _local_now() + dt.timedelta(microseconds=1))
        C.schedule_run(daily_timer_callback, next_check, 0,
                       None, "qmt_daily_collection")
        _log("INFO", "SCHEDULE", "kind=daily next_check={}".format(next_check))


def calendar_schedule_callback(C, now=None):
    now = now or _local_now()
    if not _calendar_update_due(now):
        return None
    return _refresh_calendar_and_maybe_collect(C, now)


def daily_schedule_callback(C, now=None):
    now = now or _local_now()
    if not _inside_window(now):
        return
    return _refresh_calendar_and_maybe_collect(C, now)


def heartbeat_schedule_callback(C):
    state = "collecting" if _COLLECTING else "idle"
    _write_heartbeat(state, _CURRENT)


def _refresh_calendar_and_maybe_collect(C, now):
    if _COLLECTING:
        _log("INFO", "CALENDAR_UPDATE", "state=SKIP reason=COLLECTING")
        return {"result": "SKIP", "action": "COLLECTING"}
    result = _refresh_trading_calendar(C, now.strftime("%Y%m%d"))
    if result.get("result") != "PASS":
        return result
    if not _inside_window(now):
        _log("INFO", "CALENDAR_UPDATE",
             "state=READY collection_gate=WAIT_UNTIL_15_30")
        return result
    run_due_once(C, now)
    return result


def _refresh_trading_calendar(C, today):
    global _CALENDAR_UPDATING
    if _CALENDAR_UPDATING:
        _log("INFO", "CALENDAR_UPDATE", "state=SKIP reason=BUSY")
        return {"result": "SKIP", "action": "BUSY"}
    _CALENDAR_UPDATING = True
    try:
        _log("INFO", "CALENDAR_UPDATE", "state=START today={}".format(today))
        count = (_strict_calendar_date(today) -
                 _strict_calendar_date(CALENDAR_START_DATE)).days + 1
        if count <= 0:
            raise ValueError("calendar start is after today")
        existing = _read_existing_calendar(today)
        market_dates = {}
        for market, reference in CALENDAR_REFERENCES:
            raw = C.get_trading_dates(reference, CALENDAR_START_DATE, today,
                                      count, "1d")
            market_dates[market] = _validate_calendar_api_dates(
                raw, CALENDAR_START_DATE, today, count)
            _log("INFO", "CALENDAR_UPDATE",
                 "market={} reference={} dates={}".format(
                 market, reference, market_dates[market]))
        if (market_dates["SH"] != market_dates["SZ"] or
                market_dates["SH"] != market_dates["BJ"]):
            raise ValueError("three-market calendar difference: {}".format(
                {market: market_dates[market]
                 for market in ("SH", "SZ", "BJ")}))
        observed = market_dates["SH"]
        action = _calendar_transition_action(existing, observed)
        if action != "NO_CHANGE":
            _atomic_json(TRADING_CALENDAR_PATH, {
                "schema_version": 1, "market": "CN_A",
                "trade_dates": observed})
        _log("INFO", "CALENDAR_UPDATE",
             "state=PASS action={} today_observed={} trade_date_count={}".format(
             action, str(today in observed).lower(), len(observed)))
        return {"result": "PASS", "action": action,
                "today_observed": today in observed,
                "trade_dates": observed}
    except Exception as exc:
        _log("ERROR", "CALENDAR_UPDATE",
             "state=FAIL error={} traceback={}".format(
             _error(exc), json.dumps(traceback.format_exc(), ensure_ascii=True)))
        return {"result": "FAIL", "action": "STOP", "reason": _error(exc)}
    finally:
        _CALENDAR_UPDATING = False


def _strict_calendar_date(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{8}", value):
        raise ValueError("expected YYYYMMDD string: {!r}".format(value))
    return dt.datetime.strptime(value, "%Y%m%d").date()


def _normalize_calendar_date(value):
    shanghai = dt.timezone(dt.timedelta(hours=8))
    if isinstance(value, dt.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(shanghai)
        return value.strftime("%Y%m%d")
    if isinstance(value, dt.date):
        return value.strftime("%Y%m%d")
    if isinstance(value, bool):
        raise TypeError("boolean is not a date")
    if isinstance(value, numbers.Integral):
        text = str(int(value))
        if len(text) in (10, 13) and int(value) > 0:
            seconds = int(value) / (1000.0 if len(text) == 13 else 1.0)
            return dt.datetime.fromtimestamp(seconds, shanghai).strftime("%Y%m%d")
        value = text
    if isinstance(value, str):
        for pattern, fmt in ((r"[0-9]{8}", "%Y%m%d"),
                             (r"[0-9]{4}-[0-9]{2}-[0-9]{2}", "%Y-%m-%d"),
                             (r"[0-9]{14}", "%Y%m%d%H%M%S")):
            if re.fullmatch(pattern, value):
                return dt.datetime.strptime(value, fmt).strftime("%Y%m%d")
    raise ValueError("unsupported calendar date: {!r}".format(value))


def _validate_calendar_dates(dates, start, end):
    if not isinstance(dates, list):
        raise TypeError("trade_dates must be a list")
    parsed = [_strict_calendar_date(value) for value in dates]
    if len(set(dates)) != len(dates) or dates != sorted(dates):
        raise ValueError("trade dates must be unique and sorted")
    if any(value < start or value > end for value in dates):
        raise ValueError("trade dates outside requested range")
    if any(value.weekday() >= 5 for value in parsed):
        raise ValueError("weekend returned as trade date")
    return list(dates)


def _validate_calendar_api_dates(raw, start, end, count):
    if raw is None or isinstance(raw, (str, bytes, dict, set, frozenset)):
        raise TypeError("expected ordered calendar date sequence")
    items = list(itertools.islice(iter(raw), count + 1))
    if len(items) > count:
        raise ValueError("calendar response exceeds requested count")
    return _validate_calendar_dates(
        [_normalize_calendar_date(item) for item in items], start, end)


def _read_existing_calendar(today):
    if not os.path.isfile(TRADING_CALENDAR_PATH):
        return None
    value = _read_json(TRADING_CALENDAR_PATH)
    if (not isinstance(value, dict) or
            set(value) != {"schema_version", "market", "trade_dates"} or
            type(value.get("schema_version")) is not int or
            value.get("schema_version") != 1 or value.get("market") != "CN_A"):
        raise ValueError("invalid existing trading calendar")
    return _validate_calendar_dates(
        value["trade_dates"], CALENDAR_START_DATE, today)


def _calendar_transition_action(existing, observed):
    if existing is None:
        return "CREATE"
    missing = sorted(set(existing) - set(observed))
    added = sorted(set(observed) - set(existing))
    historical = [value for value in added if existing and value <= existing[-1]]
    if missing or historical:
        raise ValueError("sealed calendar history conflict: missing={} historical={}".
                         format(missing, historical))
    return "UPDATE" if added else "NO_CHANGE"


def run_due_once(C, now=None):
    global _COLLECTING, _RUN_STARTED
    now = now or dt.datetime.now()
    if _COLLECTING:
        _log("INFO", "LOCK", "daily task already collecting; skip")
        return None
    ledger = _load_ledger()
    if ACCEPTANCE_SMOKE:
        target = ACCEPTANCE_TARGET_TRADE_DATE
        if ledger.get("tasks", {}).get(target, {}).get("status") == "success":
            _log("INFO", "ACCEPTANCE_SMOKE", "target={} already successful; skip".
                 format(target))
            return None
    else:
        decision = _calendar_readiness(ledger, now.strftime("%Y%m%d"))
        _log_calendar_readiness(decision)
        target = decision["target"]
    if target is None:
        return None
    try:
        _resource_preflight()
    except Exception as exc:
        error = _error(exc)
        _write_heartbeat("failed", {"error": error})
        _log("ERROR", "RESOURCE_GATE", "target={} reason={}".format(
             target, error))
        return None
    _ensure_pending(target)
    if not _acquire_lock(DAILY_LOCK_NAME):
        return None
    if not _acquire_lock(HEAVY_LOCK_NAME):
        _release_lock(DAILY_LOCK_NAME)
        return None
    _log("INFO", "LOCK", "daily=ACQUIRED qmt_heavy=ACQUIRED target={}".format(target))
    _COLLECTING = True
    try:
        return _collect_target(C, target)
    finally:
        _COLLECTING = False
        _RUN_STARTED = None
        _CURRENT.clear()
        _release_lock(HEAVY_LOCK_NAME)
        _release_lock(DAILY_LOCK_NAME)
        gc.collect()


def _collect_target(C, target):
    global _CALLS, _RESOURCES, _RUN_STARTED, _RESOURCE_SUMMARY
    prefix = "acceptance_daily_" if ACCEPTANCE_SMOKE else "daily_"
    run_id = _new_id(prefix + target)
    output_root = _active_output_root()
    staging = os.path.join(output_root, "staging", run_id)
    completed = os.path.join(output_root, "completed", "trade_date=" + target,
                             run_id)
    failed = os.path.join(output_root, "failed", "trade_date=" + target, run_id)
    os.makedirs(staging)
    _CURRENT.update({"run_id": run_id, "target_trade_date": target,
                     "collection_started_at": _now(), "stage": "starting"})
    _mark_running(target, run_id, staging, completed)
    _CALLS = _JsonlWriter(os.path.join(staging, "calls.jsonl"))
    _RESOURCES = _JsonlWriter(os.path.join(staging, "resources.jsonl"))
    _RUN_STARTED = time.perf_counter()
    _RESOURCE_SUMMARY = {"starting_process_handle_count": None,
        "max_process_handle_count_observed": None,
        "collection_end_process_handle_count": None}
    manifest = _new_manifest(run_id, target)
    _log("INFO", "TARGET", "run_id={} target_trade_date={}".format(run_id, target))
    _write_heartbeat("collecting", _CURRENT)
    try:
        sample = _sample_resources(staging, "run_start")
        _RESOURCE_SUMMARY["starting_process_handle_count"] = sample.get(
            "process_handle_count")
        _set_stage("universe")
        symbols, universe = _freeze_universe(C)
        _atomic_json(os.path.join(staging, "universe.json"), universe)
        manifest["universe_count"] = len(symbols)
        manifest["universe_sha256"] = universe["sha256"]
        _log("INFO", "UNIVERSE", "actual_count={} sha256={} source=sector gate=PASS".
             format(len(symbols), universe["sha256"]))
        previous = _load_ledger().get("last_universe_count")
        if (not ACCEPTANCE_SMOKE and previous and
                (len(symbols) < previous * 0.8 or len(symbols) > previous * 1.2)):
            raise RuntimeError("universe count changed by more than 20 percent")
        download_stats = _download_all(symbols, target, staging)
        manifest["retry_statistics"]["download"] = download_stats
        routes, anomalies = _read_all(C, symbols, target, staging)
        manifest["routes"] = routes
        manifest["retry_statistics"]["read"] = _aggregate_route_calls(routes)
        manifest["empty_symbols"] = sorted(anomalies["empty"])
        manifest["missing_symbols"] = sorted(anomalies["missing"])
        _require_min_route_coverage(routes, len(symbols))
        end_sample = _sample_resources(staging, "collection_end")
        _RESOURCE_SUMMARY["collection_end_process_handle_count"] = end_sample.get(
            "process_handle_count")
        manifest["collection_completed_at"] = _now()
        manifest["collection_wall_seconds"] = time.perf_counter() - _RUN_STARTED
        _log("INFO", "COLLECTION_COMPLETE", "run_id={} symbols={} routes=18 "
             "wall_seconds={:.1f}".format(run_id, len(symbols),
             manifest["collection_wall_seconds"]))
        manifest["resource_summary"] = dict(_RESOURCE_SUMMARY)
        _CALLS.close()
        _RESOURCES.close()
        _CALLS = None
        _RESOURCES = None
        _set_stage("finalization")
        manifest["published_at"] = _now()
        manifest["files"] = _inventory(staging, exclude=("manifest.json",
                                                          "manifest.sha256"))
        _atomic_json(os.path.join(staging, "manifest.json"), manifest)
        manifest_sha = _sha256(os.path.join(staging, "manifest.json"))
        _atomic_text(os.path.join(staging, "manifest.sha256"), manifest_sha)
        _validate_staging(staging)
        os.makedirs(os.path.dirname(completed), exist_ok=True)
        _log("INFO", "PUBLISH", "run_id={} state=START destination={}".format(
            run_id, completed))
        os.replace(staging, completed)
        success = {"schema_version": SCHEMA_VERSION, "task_kind": TASK_KIND,
                   "run_id": run_id, "target_trade_date": target,
                   "acceptance_smoke": ACCEPTANCE_SMOKE,
                   "manifest_sha256": manifest_sha, "published_at": _now()}
        _atomic_json(os.path.join(completed, "SUCCESS"), success)
        _mark_success(target, run_id, completed, manifest_sha, len(symbols))
        _log("INFO", "SUCCESS", "run_id={} target={} output={}".format(
            run_id, target, completed))
        _log("INFO", "COMPLETION", "task=DAILY run_id={} symbols={} routes=18 "
             "retries={} unresolved_final_failures=0 output={} "
             "note=run_complete_!=_offline_validation".
             format(run_id, len(symbols),
             download_stats["recovered_retry_successes"] +
             manifest["retry_statistics"]["read"]["recovered_retry_successes"],
             completed))
        _write_heartbeat("idle")
        return completed
    except Exception as exc:
        _close_writers()
        error = _error(exc)
        try:
            _atomic_json(os.path.join(staging, "failure.json"), {
                "run_id": run_id, "target_trade_date": target,
                "failed_at": _now(), "error": error,
                "traceback": traceback.format_exc()})
            os.makedirs(os.path.dirname(failed), exist_ok=True)
            if os.path.isdir(staging):
                os.replace(staging, failed)
        finally:
            _mark_failed(target, run_id, error, failed)
            _write_heartbeat("failed", dict(_CURRENT, error=error))
            _log("ERROR", "STOP", "run_id={} reason={}".format(run_id, error))
        return None


def _download_all(symbols, target, output_dir):
    total = _new_call_stats()
    consecutive = 0
    for period, qmt_period in BASE_PERIODS:
        _set_stage("base_download", period=period)
        started = time.perf_counter()
        for index, symbol in enumerate(symbols, 1):
            context = {"call_type": "download", "period": period,
                       "qmt_period": qmt_period, "symbol": symbol}
            ok, value, error, attempts = _retry_call(
                lambda s=symbol, p=qmt_period: download_history_data(
                    s, p, target, target), context)
            _merge_call_stats(total, attempts, ok)
            del value
            if not ok:
                consecutive += 1
                if consecutive >= STOP_THRESHOLDS["max_consecutive_final_failures"]:
                    raise RuntimeError("download consecutive final failure limit")
                raise RuntimeError("download final failure: {} {}".format(symbol, error))
            consecutive = 0
            if index % DOWNLOAD_PROGRESS_EVERY_SYMBOLS == 0 or index == len(symbols):
                elapsed = time.perf_counter() - started
                _log("INFO", "DOWNLOAD_PROGRESS", "period={} completed={}/{} "
                     "percentage={:.2f} elapsed={:.1f}s rate={:.2f}/s retries={} "
                     "final_failures={}".format(period, index, len(symbols),
                     100.0 * index / len(symbols), elapsed,
                     index / elapsed if elapsed else 0.0,
                     total["recovered_retry_successes"], total["final_failures"]))
                _refresh_locks()
                _write_heartbeat("collecting", _CURRENT)
        _sample_resources(output_dir, "after_download", period=period)
        _log("INFO", "STAGE", "name=base_download period={} state=DONE "
             "elapsed={:.1f}s".format(period, time.perf_counter() - started))
    return total


def _read_all(C, symbols, target, output_dir):
    routes = []
    anomalies = {"empty": set(), "missing": set()}
    batches = list(_batches(symbols, READ_BATCH_SIZE))
    for period, qmt_period, adjustment, qmt_adjustment in ROUTES:
        _set_stage("read_route", period=period, adjustment=adjustment)
        route = {"period": period, "qmt_period": qmt_period,
                 "adjustment": adjustment, "qmt_adjustment": qmt_adjustment,
                 "batch_count": len(batches), "row_count": 0, "byte_count": 0,
                 "schema": None, "first_time": None, "last_time": None,
                 "files": [], "empty_symbols": [], "missing_symbols": [],
                 "call_statistics": _new_call_stats()}
        route_started = time.perf_counter()
        fallback_batches = 0
        for batch_index, batch in enumerate(batches, 1):
            batch_started = time.perf_counter()
            _CURRENT["batch_index"] = batch_index
            context = {"call_type": "read", "period": period,
                       "qmt_period": qmt_period, "adjustment": adjustment,
                       "qmt_adjustment": qmt_adjustment,
                       "batch_index": batch_index,
                       "batch_symbol_sha256": _symbol_hash(batch)}
            ok, data, error, attempts = _retry_call(
                lambda b=list(batch), p=qmt_period, a=qmt_adjustment:
                C.get_market_data_ex([], b, period=p, start_time=target,
                    end_time=target, count=-1, dividend_type=a,
                    fill_data=False, subscribe=False), context)
            _merge_call_stats(route["call_statistics"], attempts, ok)
            if not ok:
                fallback_batches += 1
                if fallback_batches > MAX_READ_FALLBACK_BATCHES_PER_ROUTE:
                    raise RuntimeError("read fallback batch limit exceeded")
                data = _read_batch_symbol_fallback(
                    C, batch, target, period, qmt_period, adjustment,
                    qmt_adjustment, batch_index, route["call_statistics"])
            exports, schema, empty, missing, rows, first_time, last_time = (
                _prepare_batch(data, batch))
            route["empty_symbols"].extend(empty)
            route["missing_symbols"].extend(missing)
            anomalies["empty"].update(empty)
            anomalies["missing"].update(missing)
            if schema:
                if route["schema"] is None:
                    route["schema"] = schema
                elif route["schema"] != schema:
                    raise RuntimeError("schema changed inside route")
            if exports:
                name = "{}_{}_batch_{:05d}.csv".format(period, adjustment,
                                                        batch_index)
                path = os.path.join(output_dir, name)
                combined = pd.concat(exports, ignore_index=True)
                combined.to_csv(path, index=False, encoding="utf-8")
                size = os.path.getsize(path)
                entry = {"file": name, "sha256": _sha256(path), "bytes": size,
                         "rows": rows, "input_symbols": list(batch),
                         "input_symbol_sha256": _symbol_hash(batch),
                         "first_time": first_time, "last_time": last_time}
                route["files"].append(entry)
                route["row_count"] += rows
                route["byte_count"] += size
                route["first_time"] = _min_text(route["first_time"], first_time)
                route["last_time"] = _max_text(route["last_time"], last_time)
                del combined
            del data
            del exports
            gc.collect()
            sample = _sample_resources(output_dir, "read_batch", period,
                                       adjustment, batch_index)
            batch_seconds = time.perf_counter() - batch_started
            if batch_seconds > STOP_THRESHOLDS["max_batch_seconds"]:
                raise RuntimeError("read batch deadline exceeded")
            if batch_index % READ_PROGRESS_EVERY_BATCHES == 0 or batch_index == len(batches):
                _log("INFO", "READ_PROGRESS", "period={} adjustment={} "
                     "batches={}/{} symbols={}/{} percentage={:.2f} "
                     "route_elapsed={:.1f}s total_elapsed={:.1f}s retries={} "
                     "final_failures={} rows={} bytes={}".format(period,
                     adjustment, batch_index, len(batches),
                     min(batch_index * READ_BATCH_SIZE, len(symbols)), len(symbols),
                     100.0 * batch_index / len(batches),
                     time.perf_counter() - route_started,
                     time.perf_counter() - _RUN_STARTED,
                     route["call_statistics"]["recovered_retry_successes"],
                     route["call_statistics"]["final_failures"],
                     route["row_count"], route["byte_count"]))
                _refresh_locks()
                _write_heartbeat("collecting", _CURRENT)
            if batch_index % RESOURCE_PROGRESS_EVERY_BATCHES == 0:
                _log_resource(sample)
        _log("INFO", "STAGE", "name=read_route period={} adjustment={} "
             "state=DONE elapsed={:.1f}s rows={} bytes={}".format(period,
             adjustment, time.perf_counter() - route_started,
             route["row_count"], route["byte_count"]))
        routes.append(route)
    return routes, anomalies


def _read_batch_symbol_fallback(C, batch, target, period, qmt_period,
                                adjustment, qmt_adjustment, batch_index, stats):
    data = {}
    stats["fallback_batches"] += 1
    for symbol in batch:
        context = {"call_type": "read_symbol_fallback", "period": period,
                   "qmt_period": qmt_period, "adjustment": adjustment,
                   "qmt_adjustment": qmt_adjustment,
                   "batch_index": batch_index, "symbol": symbol}
        ok, value, error, attempts = _retry_call(
            lambda s=symbol, p=qmt_period, a=qmt_adjustment:
            C.get_market_data_ex([], [s], period=p, start_time=target,
                end_time=target, count=-1, dividend_type=a,
                fill_data=False, subscribe=False), context)
        stats["fallback_symbol_calls"] += 1
        stats["fallback_attempts"] += attempts
        if ok and isinstance(value, dict):
            if symbol in value:
                data[symbol] = value[symbol]
        else:
            detail = _error(error) if not ok else "non-dict QMT response"
            raise RuntimeError("read fallback symbol failure: {} {}".format(
                symbol, detail))
    return data


def _require_min_route_coverage(routes, universe_count):
    if universe_count <= 0:
        raise RuntimeError("route coverage requires non-empty universe")
    failed = []
    for route in routes:
        unavailable = len(set(route["empty_symbols"]) |
                          set(route["missing_symbols"]))
        nonempty = universe_count - unavailable
        ratio = float(nonempty) / universe_count
        status = "PASS" if ratio >= MIN_ROUTE_SYMBOL_COVERAGE else "RETRY"
        _log("INFO", "COVERAGE_GATE", "period={} adjustment={} nonempty={}/{} "
             "percentage={:.2f} threshold={:.2f} status={}".format(
             route["period"], route["adjustment"], nonempty, universe_count,
             ratio * 100.0, MIN_ROUTE_SYMBOL_COVERAGE * 100.0, status))
        if ratio < MIN_ROUTE_SYMBOL_COVERAGE:
            failed.append("{}/{}={:.2f}%".format(
                route["period"], route["adjustment"], ratio * 100.0))
    if failed:
        raise RuntimeError("route coverage below 90 percent; retry required: " +
                           ", ".join(failed))


def _prepare_batch(data, batch):
    if not isinstance(data, dict):
        raise TypeError("QMT result is not dict")
    exports, empty, missing = [], [], []
    schema, rows, first_time, last_time = None, 0, None, None
    for symbol in batch:
        frame = data.get(symbol)
        if frame is None or not hasattr(frame, "columns"):
            missing.append(symbol)
            continue
        if len(frame) == 0:
            empty.append(symbol)
            continue
        out = frame.copy()
        indexes = [str(value) for value in frame.index]
        if "qmt_symbol" in out.columns:
            raise RuntimeError("QMT returned reserved qmt_symbol column")
        if "qmt_index" in out.columns:
            if [str(v) for v in out["qmt_index"]] != indexes:
                raise RuntimeError("qmt_index differs from DataFrame index")
        else:
            out.insert(0, "qmt_index", indexes)
        out.insert(0, "qmt_symbol", [symbol] * len(out))
        out = out.reset_index(drop=True)
        current = [str(value) for value in out.columns]
        if schema is None:
            schema = current
        elif schema != current:
            raise RuntimeError("schema changed inside batch")
        first_time = _min_text(first_time, min(indexes))
        last_time = _max_text(last_time, max(indexes))
        rows += len(out)
        exports.append(out)
    return exports, schema, empty, missing, rows, first_time, last_time


def _retry_call(invoke, context):
    last = None
    attempts = 0
    for attempt in range(1, MAX_ATTEMPTS + 1):
        attempts += 1
        started = time.perf_counter()
        try:
            value = invoke()
            duration = time.perf_counter() - started
            ok, last = True, None
        except Exception as exc:
            value = None
            duration = time.perf_counter() - started
            ok, last = False, exc
        record = dict(context)
        record.update({"timestamp": _now(), "attempt": attempt,
                       "duration_seconds": duration, "success": ok,
                       "error": None if ok else _error(last)})
        _CALLS.append(record)
        if duration > STOP_THRESHOLDS["qmt_unresponsive_seconds"]:
            raise RuntimeError("QMT call exceeded unresponsive threshold")
        if ok:
            return True, value, None, attempts
        event = "RETRY" if attempt < MAX_ATTEMPTS else "FINAL_FAILURE"
        level = "WARN" if attempt < MAX_ATTEMPTS else "ERROR"
        _log(level, event, "context={} attempt={}/{} error={}".format(
            context, attempt, MAX_ATTEMPTS, _error(last)))
        if attempt < MAX_ATTEMPTS:
            time.sleep(RETRY_DELAY_SECONDS)
    return False, None, last, attempts


def _freeze_universe(C):
    if ACCEPTANCE_SMOKE:
        symbols = sorted(set(str(v).strip() for v in ACCEPTANCE_SYMBOLS
                             if str(v).strip()))
        if (len(symbols) != 1 or len(symbols) != len(ACCEPTANCE_SYMBOLS)):
            raise RuntimeError("invalid acceptance smoke symbols")
        return symbols, {"schema_version": 1, "source": "acceptance_smoke",
            "sources": [{"name": "ACCEPTANCE_SYMBOLS", "count": len(symbols)}],
            "generated_at": _now(), "selected_count": len(symbols),
            "sha256": _symbol_hash(symbols), "symbols": symbols,
            "acceptance_smoke": True}
    all_symbols, sources = [], []
    for sector in SECTOR_NAMES:
        values = list(C.get_stock_list_in_sector(sector) or [])
        if not values:
            raise RuntimeError("configured sector is empty: {!r}".format(sector))
        sources.append({"name": sector, "count": len(values)})
        all_symbols.extend(values)
    symbols = sorted(set(str(v).strip() for v in all_symbols if str(v).strip()))
    if not symbols:
        raise RuntimeError("universe is empty")
    return symbols, {"schema_version": 1, "source": "sector",
                     "sources": sources, "generated_at": _now(),
                     "selected_count": len(symbols),
                     "sha256": _symbol_hash(symbols), "symbols": symbols}


def _new_manifest(run_id, target):
    return {"schema_version": SCHEMA_VERSION, "task_kind": TASK_KIND,
        "source": "qmt_builtin", "run_id": run_id,
        "acceptance_smoke": ACCEPTANCE_SMOKE,
        "acceptance_symbols": (list(ACCEPTANCE_SYMBOLS)
                               if ACCEPTANCE_SMOKE else None),
        "target_trade_date": target, "started_at": _now(),
        "collection_completed_at": None, "published_at": None,
        "universe_count": None, "universe_sha256": None,
        "universe_file": "universe.json", "read_batch_size": READ_BATCH_SIZE,
        "base_download_periods": [p for p, q in BASE_PERIODS],
        "routes": [], "qmt_call_contract": {"count": -1,
            "fill_data": False, "subscribe": False},
        "retry_contract": {"max_attempts": MAX_ATTEMPTS,
                           "retry_delay_seconds": RETRY_DELAY_SECONDS},
        "post_run_acceptance": {
            "download_recovered_retry_rate_max": 0.005,
            "read_recovered_retry_rate_max": 0.005,
            "download_final_failures_required": 0,
            "read_unresolved_final_failures_required": 0,
            "max_read_fallback_batches_per_route":
                MAX_READ_FALLBACK_BATCHES_PER_ROUTE},
        "retry_statistics": {"download": None, "read": None},
        "process_handle_policy": PROCESS_HANDLE_POLICY,
        "resource_summary": None, "files": []}


def _validate_staging(path):
    manifest = _read_json(os.path.join(path, "manifest.json"))
    if len(manifest.get("routes", [])) != 18:
        raise RuntimeError("manifest route count is not 18")
    if manifest["retry_statistics"]["download"]["final_failures"] != 0:
        raise RuntimeError("download final failures")
    read_stats = manifest["retry_statistics"]["read"]
    if (read_stats["unresolved_final_failures"] != 0 or
            read_stats["final_failures"] != read_stats["fallback_batches"]):
        raise RuntimeError("unresolved read final failures")
    for kind in ("download", "read"):
        stats = manifest["retry_statistics"][kind]
        rate = (float(stats["recovered_retry_successes"]) /
                stats["logical_calls"] if stats["logical_calls"] else 0.0)
        limit = manifest["post_run_acceptance"][
            kind + "_recovered_retry_rate_max"]
        if rate > limit:
            raise RuntimeError(kind + " recovered retry rate exceeded")
    universe = _read_json(os.path.join(path, manifest["universe_file"]))
    if _symbol_hash(universe["symbols"]) != manifest["universe_sha256"]:
        raise RuntimeError("universe hash mismatch")
    for entry in manifest["files"]:
        file_path = os.path.join(path, entry["file"])
        if not os.path.isfile(file_path) or _sha256(file_path) != entry["sha256"]:
            raise RuntimeError("inventory hash mismatch: " + entry["file"])


def _inventory(root, exclude=()):
    result = []
    for name in sorted(os.listdir(root)):
        path = os.path.join(root, name)
        if os.path.isfile(path) and name not in exclude and not name.endswith(".tmp"):
            result.append({"file": name, "bytes": os.path.getsize(path),
                           "sha256": _sha256(path)})
    return result


def _load_calendar():
    value = _read_json(TRADING_CALENDAR_PATH)
    dates = value.get("trade_dates")
    if value.get("schema_version") != 1 or not isinstance(dates, list):
        raise RuntimeError("invalid trading calendar schema")
    normalized = sorted(set(str(v).replace("-", "") for v in dates))
    if any(len(v) != 8 or not v.isdigit() for v in normalized):
        raise RuntimeError("invalid trading date")
    return normalized


def _next_missing_trade_date(ledger, through_date):
    success = set(v for v, task in ledger.get("tasks", {}).items()
                  if task.get("status") == "success")
    return _decide_calendar_readiness(
        _load_calendar(), success, through_date)["target"]


def _decide_calendar_readiness(calendar_dates, successful_dates, today):
    success = set(successful_dates)
    for value in calendar_dates:
        if COLLECTION_START_TRADE_DATE <= value <= today and value not in success:
            return {"status": "PENDING", "target": value, "today": today,
                    "today_observed": today in calendar_dates}
    status = ("NO_PENDING_CONFIRMED" if today in calendar_dates else
              "WAIT_CALENDAR_FRESHNESS")
    return {"status": status, "target": None, "today": today,
            "today_observed": today in calendar_dates}


def _calendar_readiness(ledger, today):
    success = set(value for value, task in ledger.get("tasks", {}).items()
                  if task.get("status") == "success")
    return _decide_calendar_readiness(_load_calendar(), success, today)


def _log_calendar_readiness(decision):
    _log("INFO", "CALENDAR_FRESHNESS", "DAILY_CALENDAR_TODAY={}".
         format(decision["today"]))
    _log("INFO", "CALENDAR_FRESHNESS", "DAILY_CALENDAR_TODAY_OBSERVED={}".
         format(str(decision["today_observed"]).lower()))
    _log("INFO", "CALENDAR_FRESHNESS", "DAILY_CALENDAR_PENDING_TARGET={}".
         format(decision["target"] or "null"))
    _log("INFO", "CALENDAR_FRESHNESS", "DAILY_CALENDAR_READINESS={}".
         format(decision["status"]))
    if decision["status"] == "WAIT_CALENDAR_FRESHNESS":
        _log("INFO", "CALENDAR_FRESHNESS",
             "DAILY_CALENDAR_WAIT_REASON=TODAY_NOT_OBSERVED_AND_NO_KNOWN_PENDING")


def _new_ledger():
    return {"schema_version": 1, "task_kind": TASK_KIND,
            "last_success_trade_date": None, "last_universe_count": None,
            "tasks": {}, "updated_at": _now()}


def _load_ledger():
    path = _active_ledger_path()
    if not os.path.isfile(path):
        return _new_ledger()
    value = _read_json(path)
    if value.get("schema_version") != 1 or value.get("task_kind") != TASK_KIND:
        raise RuntimeError("invalid DAILY ledger")
    return value


def _save_ledger(value):
    value["updated_at"] = _now()
    _atomic_json(_active_ledger_path(), value)


def _mark_running(target, run_id, staging, completed):
    ledger = _load_ledger()
    task = ledger["tasks"].setdefault(target, {"status": "pending", "attempts": []})
    task["status"] = "running"
    task["attempts"].append({"run_id": run_id, "status": "running",
        "started_at": _now(), "staging_path": staging,
        "completed_path": completed})
    _save_ledger(ledger)


def _ensure_pending(target):
    ledger = _load_ledger()
    if target not in ledger["tasks"]:
        ledger["tasks"][target] = {"status": "pending", "attempts": []}
        _save_ledger(ledger)


def _mark_failed(target, run_id, error, failed_path):
    ledger = _load_ledger()
    task = ledger["tasks"][target]
    task["status"] = "failed"
    attempt = next(a for a in reversed(task["attempts"]) if a["run_id"] == run_id)
    attempt.update({"status": "failed", "completed_at": _now(),
                    "error": error, "failed_path": failed_path})
    _save_ledger(ledger)


def _mark_success(target, run_id, path, manifest_sha, universe_count):
    ledger = _load_ledger()
    task = ledger["tasks"][target]
    task["status"] = "success"
    attempt = next(a for a in reversed(task["attempts"]) if a["run_id"] == run_id)
    attempt.update({"status": "success", "completed_at": _now(),
                    "completed_path": path, "manifest_sha256": manifest_sha})
    ledger["last_success_trade_date"] = max(
        target, ledger.get("last_success_trade_date") or target)
    ledger["last_universe_count"] = universe_count
    _save_ledger(ledger)


def _recover_ledger():
    ledger = _load_ledger()
    changed = False
    for target, task in ledger.get("tasks", {}).items():
        if task.get("status") == "running":
            task["status"] = "failed"
            for attempt in task.get("attempts", []):
                if attempt.get("status") == "running":
                    attempt.update({"status": "failed", "completed_at": _now(),
                                    "error": "startup_recovery_incomplete_run"})
            changed = True
    if changed:
        _save_ledger(ledger)


def _acquire_lock(name):
    path = os.path.join(LOCK_ROOT, name + ".lock")
    token = _new_id("lock")
    try:
        os.mkdir(path)
    except OSError:
        owner_path = os.path.join(path, "owner.json")
        try:
            owner = _read_json(owner_path)
            stale = time.time() - float(owner.get("refreshed_epoch", 0)) > LOCK_LEASE_SECONDS
        except Exception:
            stale = True
        if not stale:
            _log("INFO", "LOCK", "name={} result=BUSY".format(name))
            return False
        shutil.rmtree(path)
        os.mkdir(path)
        _log("WARN", "LOCK", "name={} stale_lock=RECOVERED".format(name))
    owner = {"schema_version": 1, "name": name, "token": token,
             "startup_id": _STARTUP_ID, "acquired_at": _now(),
             "refreshed_epoch": time.time()}
    _atomic_json(os.path.join(path, "owner.json"), owner)
    _LOCKS.append((name, token))
    return True


def _refresh_locks():
    for name, token in list(_LOCKS):
        path = os.path.join(LOCK_ROOT, name + ".lock", "owner.json")
        owner = _read_json(path)
        if owner.get("token") != token:
            raise RuntimeError("lock ownership lost: " + name)
        owner["refreshed_epoch"] = time.time()
        owner["refreshed_at"] = _now()
        _atomic_json(path, owner)


def _release_lock(name):
    for held in list(_LOCKS):
        if held[0] == name:
            path = os.path.join(LOCK_ROOT, name + ".lock")
            try:
                owner = _read_json(os.path.join(path, "owner.json"))
                if owner.get("token") == held[1]:
                    shutil.rmtree(path)
            finally:
                _LOCKS.remove(held)


def _release_all_locks():
    for name, token in list(_LOCKS):
        _release_lock(name)


def _write_heartbeat(state, extra=None):
    value = {"schema_version": 1, "task_kind": TASK_KIND,
             "startup_id": _STARTUP_ID, "timestamp": _now(), "state": state}
    if state == "collecting":
        for key in ("run_id", "target_trade_date", "collection_started_at",
                    "stage", "period", "adjustment", "batch_index"):
            if key in (extra or {}):
                value[key] = extra[key]
    if state == "failed" and extra and extra.get("error"):
        value["error"] = extra["error"]
    _atomic_json(_active_heartbeat_path(), value)


def _set_stage(stage, period=None, adjustment=None):
    _CURRENT.update({"stage": stage, "period": period,
                     "adjustment": adjustment, "batch_index": None})
    _write_heartbeat("collecting", _CURRENT)
    _log("INFO", "STAGE", "name={} period={} adjustment={} state=START".format(
        stage, period, adjustment))


def _sample_resources(output_dir, stage, period=None, adjustment=None,
                      batch_index=None):
    values, errors = _windows_resources()
    values.update({"timestamp": _now(), "stage": stage, "period": period,
                   "adjustment": adjustment, "batch_index": batch_index,
                   "disk_free_bytes": shutil.disk_usage(output_dir).free,
                   "errors": errors})
    _RESOURCES.append(values)
    handles = values.get("process_handle_count")
    current_max = _RESOURCE_SUMMARY.get("max_process_handle_count_observed")
    if handles is not None and (current_max is None or handles > current_max):
        _RESOURCE_SUMMARY["max_process_handle_count_observed"] = handles
    _enforce_resources(values)
    return values


def _resource_preflight():
    values, errors = _windows_resources()
    values.update({"errors": errors,
                   "disk_free_bytes": shutil.disk_usage(
                       _active_output_root()).free})
    _log_resource(values)
    _enforce_resources(values)
    return values


def _enforce_resources(values):
    if values["errors"] and STOP_THRESHOLDS["stop_on_resource_sampling_error"]:
        raise RuntimeError("resource sampling error: {}".format(values["errors"]))
    checks = (("available_memory_bytes", "min_available_memory_bytes", "min"),
              ("current_working_set_bytes", "max_current_working_set_bytes", "max"),
              ("peak_working_set_bytes", "max_peak_working_set_bytes", "max"),
              ("disk_free_bytes", "min_disk_free_bytes", "min"))
    for field, threshold, direction in checks:
        actual = values.get(field)
        if actual is None:
            raise RuntimeError("required resource unavailable: " + field)
        limit = STOP_THRESHOLDS[threshold]
        if (direction == "min" and actual < limit) or (direction == "max" and actual > limit):
            raise RuntimeError("resource threshold breached: " + field)
    if (_COLLECTING and _RUN_STARTED is not None and
            time.perf_counter() - _RUN_STARTED > STOP_THRESHOLDS["max_task_seconds"]):
        raise RuntimeError("task deadline exceeded")


def _windows_resources():
    values = {"current_working_set_bytes": None, "peak_working_set_bytes": None,
              "process_handle_count": None, "available_memory_bytes": None}
    errors = []
    if os.name != "nt" or not hasattr(ctypes, "windll"):
        return values, ["windows_process_api_unavailable"]
    try:
        class Counters(ctypes.Structure):
            _fields_ = [("cb", ctypes.c_ulong), ("PageFaultCount", ctypes.c_ulong),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t), ("rest", ctypes.c_size_t * 6)]
        counters = Counters()
        counters.cb = ctypes.sizeof(counters)
        process = ctypes.windll.kernel32.GetCurrentProcess()
        if ctypes.windll.psapi.GetProcessMemoryInfo(process, ctypes.byref(counters), counters.cb):
            values["current_working_set_bytes"] = int(counters.WorkingSetSize)
            values["peak_working_set_bytes"] = int(counters.PeakWorkingSetSize)
        count = ctypes.c_ulong()
        if ctypes.windll.kernel32.GetProcessHandleCount(process, ctypes.byref(count)):
            values["process_handle_count"] = int(count.value)
        class MemoryStatus(ctypes.Structure):
            _fields_ = [("dwLength", ctypes.c_ulong), ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
                ("rest", ctypes.c_ulonglong * 5)]
        memory = MemoryStatus()
        memory.dwLength = ctypes.sizeof(memory)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(memory)):
            values["available_memory_bytes"] = int(memory.ullAvailPhys)
    except Exception as exc:
        errors.append(_error(exc))
    for key in ("current_working_set_bytes", "peak_working_set_bytes",
                "process_handle_count", "available_memory_bytes"):
        if values[key] is None:
            errors.append(key + "_unavailable")
    return values, errors


def _local_now():
    return dt.datetime.now()


def _calendar_update_due(now):
    return (now.strftime("%Y%m%d") >= CALENDAR_START_DATE and
            (now.hour, now.minute) >= (15, 20))


def _next_calendar_check(now):
    first = now.replace(hour=15, minute=20, second=0, microsecond=0)
    if first <= now:
        intervals = int((now - first).total_seconds() // 1800) + 1
        first += dt.timedelta(minutes=30 * intervals)
    return first


def _next_daily_check(now):
    start = now.replace(hour=15, minute=30, second=0, microsecond=0)
    end = now.replace(hour=23, minute=30, second=0, microsecond=0)
    if now <= start:
        return start
    if now > end:
        return start + dt.timedelta(days=1)
    minutes = int(math.ceil((now - start).total_seconds() / 1800.0))
    return start + dt.timedelta(minutes=30 * minutes)


def _inside_window(now):
    value = now.time()
    return dt.time(15, 30) <= value <= dt.time(23, 30)


def _aggregate_route_calls(routes):
    total = _new_call_stats()
    for route in routes:
        for key in total:
            total[key] += route["call_statistics"][key]
    return total


def _new_call_stats():
    return {"logical_calls": 0, "attempts": 0,
            "recovered_retry_successes": 0, "final_failures": 0,
            "fallback_batches": 0, "fallback_symbol_calls": 0,
            "fallback_attempts": 0,
            "unresolved_final_failures": 0}


def _merge_call_stats(stats, attempts, success):
    stats["logical_calls"] += 1
    stats["attempts"] += attempts
    if success and attempts > 1:
        stats["recovered_retry_successes"] += 1
    if not success:
        stats["final_failures"] += 1


def _log_resource(value):
    near = []
    checks = (("available_memory_bytes", "min_available_memory_bytes", "min"),
              ("current_working_set_bytes", "max_current_working_set_bytes", "max"),
              ("peak_working_set_bytes", "max_peak_working_set_bytes", "max"),
              ("disk_free_bytes", "min_disk_free_bytes", "min"))
    for field, threshold, direction in checks:
        actual = value.get(field)
        limit = STOP_THRESHOLDS[threshold]
        if actual is not None and ((direction == "min" and actual <= limit * 1.25)
                                   or (direction == "max" and actual >= limit * 0.8)):
            near.append(field)
    _log("WARN" if near else "INFO", "RESOURCE", "available_memory={} current_working_set={} "
         "peak_working_set={} handles={} disk_free={}".format(
         value.get("available_memory_bytes"), value.get("current_working_set_bytes"),
         value.get("peak_working_set_bytes"), value.get("process_handle_count"),
         value.get("disk_free_bytes")) + " near_threshold=" +
         (",".join(near) if near else "none"))


def _log(level, event, message):
    print("[qmt-daily][{}][{}] {}".format(level, event, message))


def _ensure_dirs():
    output_root = _active_output_root()
    for path in (STATE_ROOT, os.path.dirname(_active_ledger_path()), LOCK_ROOT,
                 os.path.join(output_root, "staging"),
                 os.path.join(output_root, "completed"),
                 os.path.join(output_root, "failed")):
        os.makedirs(path, exist_ok=True)


def _active_output_root():
    if ACCEPTANCE_SMOKE:
        return os.path.join(OUTPUT_ROOT, "acceptance_smoke")
    return OUTPUT_ROOT


def _active_ledger_path():
    if ACCEPTANCE_SMOKE:
        return os.path.join(STATE_ROOT, "acceptance_smoke", "ledger.json")
    return LEDGER_PATH


def _active_heartbeat_path():
    if ACCEPTANCE_SMOKE:
        return os.path.join(STATE_ROOT, "acceptance_smoke", "heartbeat.json")
    return HEARTBEAT_PATH


class _JsonlWriter(object):
    def __init__(self, path):
        self.handle = io.open(path, "a", encoding="utf-8")
    def append(self, value):
        self.handle.write(json.dumps(value, ensure_ascii=True, sort_keys=True) + "\n")
        self.handle.flush()
    def close(self):
        if not self.handle.closed:
            self.handle.flush()
            os.fsync(self.handle.fileno())
            self.handle.close()


def _close_writers():
    global _CALLS, _RESOURCES
    for writer in (_CALLS, _RESOURCES):
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass
    _CALLS = None
    _RESOURCES = None


def _atomic_json(path, value):
    parent = os.path.dirname(path)
    os.makedirs(parent, exist_ok=True)
    temporary = os.path.join(parent, ".tmp_" + uuid.uuid4().hex)
    with io.open(temporary, "w", encoding="utf-8") as handle:
        json.dump(value, handle, ensure_ascii=True, indent=2, sort_keys=True)
        handle.flush()
        os.fsync(handle.fileno())
    _replace_with_retry(temporary, path)


def _atomic_text(path, value):
    parent = os.path.dirname(path)
    temporary = os.path.join(parent, ".tmp_" + uuid.uuid4().hex)
    with io.open(temporary, "w", encoding="ascii") as handle:
        handle.write(value + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    _replace_with_retry(temporary, path)


def _replace_with_retry(source, destination):
    for attempt in range(ATOMIC_REPLACE_MAX_ATTEMPTS):
        try:
            os.replace(source, destination)
            return
        except PermissionError as exc:
            if attempt + 1 >= ATOMIC_REPLACE_MAX_ATTEMPTS:
                raise
            _log("WARN", "ATOMIC_REPLACE_RETRY",
                 "destination={} attempt={}/{} error={}".format(
                     destination, attempt + 1, ATOMIC_REPLACE_MAX_ATTEMPTS,
                     _error(exc)))
            time.sleep(ATOMIC_REPLACE_RETRY_SECONDS)


def _read_json(path):
    with io.open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def _sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _symbol_hash(symbols):
    return hashlib.sha256(("\n".join(symbols) + "\n").encode("ascii")).hexdigest()


def _batches(values, size):
    for offset in range(0, len(values), size):
        yield values[offset:offset + size]


def _new_id(prefix):
    return "{}_{}_{}".format(prefix, dt.datetime.now().strftime("%Y%m%dT%H%M%S"),
                              uuid.uuid4().hex[:10])


def _now():
    return dt.datetime.now().isoformat(timespec="seconds")


def _error(exc):
    return "{}: {}".format(type(exc).__name__, str(exc))[:1000]


def _min_text(left, right):
    return right if left is None else min(left, right)


def _max_text(left, right):
    return right if left is None else max(left, right)
