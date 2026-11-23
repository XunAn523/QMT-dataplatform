#coding:gbk
"""Disposable one-shot QMT DAILY feasibility probe. Not production code."""
from __future__ import print_function

import ctypes
import datetime as dt
import gc
import hashlib
import io
import json
import os
import shutil
import time
import traceback
import pandas as pd

TASK_KIND = "DAILY"
CONFIRM = "I_UNDERSTAND_THIS_IS_A_QMT_LOAD_TEST"
RUN_LABEL = "daily_full_20260828_v2_final"
TARGET_START_DATE = "20260828"
TARGET_END_DATE = "20260828"
RUN_SCOPE = "FULL_MARKET"  # SMOKE_1 | FULL_MARKET
UNIVERSE_SOURCE = "sector"
MANUAL_SYMBOLS = ("688449.SH",)
SECTOR_NAMES = (u"\u6caa\u6df1A\u80a1", u"\u4eac\u5e02A\u80a1")
SYMBOL_LIMIT = 0
READ_BATCH_SIZE = 10
ALLOW_FULL_MARKET = True
FULL_MARKET_CONFIRM = "I_CONFIRM_DAILY_FULL_MARKET_5555"
FULL_MARKET_CONFIRM_REQUIRED = "I_CONFIRM_DAILY_FULL_MARKET_5555"
EXPECTED_UNIVERSE_COUNT = 5555
EXPECTED_UNIVERSE_SHA256 = "fe992c75110fcc17f6afdf2c8c26ce73637af4044b97692d7733378c4c98d974"
SCALE_WAIVER_BASIS = "historical_5216_symbols_24_routes_same_environment"
STOP_THRESHOLDS_APPROVAL_STATUS = "APPROVED"
PROCESS_HANDLE_POLICY = "OBSERVE_ONLY"
HANDLE_POLICY_BASIS = (
    "v1_resource_stop_plus_repeat_unique_and_fixed_18_route_diagnostics"
)
STOP_THRESHOLDS = {
    "qmt_unresponsive_seconds": 120,
    "min_available_memory_bytes": 8 * 1024**3,
    "max_current_working_set_bytes": 4 * 1024**3,
    "max_peak_working_set_bytes": 6 * 1024**3,
    "max_process_handle_count": None,
    "min_disk_free_bytes": 100 * 1024**3,
    "max_consecutive_final_failures": 3,
    "max_batch_seconds": 60,
    "max_task_seconds": 8 * 60 * 60,
    "stop_on_resource_sampling_error": True,
    "stop_on_evidence_write_error": True,
}
POST_COLLECTION_COOLDOWN_OFFSETS_SECONDS = (0.0, 0.5, 1.0, 2.0, 5.0,
                                            10.0, 30.0, 60.0)
STABILITY_ACCEPTANCE_APPROVAL_STATUS = "APPROVED"
STABILITY_ACCEPTANCE = {
    "download_recovered_retry_rate_max": 0.005,
    "read_recovered_retry_rate_max": 0.005,
    "download_final_failures_required": 0,
    "read_final_failures_required": 0,
}
DOWNLOAD_PROGRESS_EVERY_SYMBOLS = 100
READ_PROGRESS_EVERY_BATCHES = 25
RESOURCE_PROGRESS_EVERY_READ_BATCHES = 100
RESOURCE_WARNING_FRACTION = 0.80
RUN_DOWNLOAD = True
RUN_READ_AND_WRITE = True
USE_INCREMENTALLY_ARGUMENT = False
MAX_ATTEMPTS = 2
RETRY_DELAY_SECONDS = 1.0
ABORT_AFTER_FINAL_FAILURES = 20
OUTPUT_ROOT = (r"D:\projects\pro\data-platform\artifacts\historical"
               r"\qmt_kline\evidence\prototypes\full_market_feasibility")
BASE_PERIODS = (("1m", "1m"), ("5m", "5m"), ("1d", "1d"))
ROUTES = (("1m", "1m"), ("5m", "5m"), ("15m", "15m"),
          ("30m", "30m"), ("1h", "1h"), ("1d", "1d"))
ADJUSTMENTS = (("none", "none"), ("qfq", "front"), ("hfq", "back"))

_RAN = False
_TIMING = None
_CALLS = None
_RESOURCES = None
_RESOURCE_ERRORS = None
_RUN_STARTED_PERF = None
_COLLECTION_COMPLETED_PERF = None
_HANDLE_OBSERVATION = None


def init(C):
    if UNIVERSE_SOURCE == "manual":
        try:
            C.set_universe(list(MANUAL_SYMBOLS))
        except Exception:
            pass
    print("[qmt-feasibility] {} waiting for after_init".format(TASK_KIND))


def after_init(C):
    _run_once(C)


def handlebar(C):
    _run_once(C)


def _run_once(C):
    global _RAN, _TIMING, _CALLS, _RESOURCES, _RESOURCE_ERRORS
    global _RUN_STARTED_PERF, _COLLECTION_COMPLETED_PERF, _HANDLE_OBSERVATION
    if _RAN:
        return
    _RAN = True
    _validate_config()
    output_dir = os.path.join(OUTPUT_ROOT, RUN_LABEL)
    if os.path.exists(output_dir):
        raise RuntimeError("output exists; choose a new RUN_LABEL")
    os.makedirs(output_dir)
    _TIMING = _new_timing()
    _RESOURCE_ERRORS = []
    _HANDLE_OBSERVATION = _new_handle_observation()
    _COLLECTION_COMPLETED_PERF = None
    _CALLS = _JsonlWriter(os.path.join(output_dir, "calls.jsonl"))
    _RESOURCES = _JsonlWriter(os.path.join(output_dir, "resources.jsonl"))
    wall_started = time.perf_counter()
    _RUN_STARTED_PERF = wall_started
    summary = _new_summary()
    try:
        _log_start()
        _sample_resource(output_dir, "run_start")
        _log("INFO", "STAGE", "name=universe state=START")
        started = time.perf_counter()
        symbols, universe = _load_symbols(C)
        _TIMING["universe_seconds"] += time.perf_counter() - started
        _validate_actual_universe(universe)
        gate = "PASS" if RUN_SCOPE == "FULL_MARKET" else "NOT_APPLICABLE"
        _log("INFO", "UNIVERSE", "actual_count={} sha256={} source={} "
             "full_market_gate={}".format(len(symbols), universe["sha256"],
                                           universe["source"], gate))
        _log("INFO", "STAGE", "name=universe state=DONE elapsed={:.3f}s".format(
            _TIMING["universe_seconds"]))
        summary["symbol_count"] = len(symbols)
        summary["universe"] = universe
        _metadata_json(os.path.join(output_dir, "universe.json"), universe)
        _sample_resource(output_dir, "after_universe")
        _checkpoint(output_dir, summary, wall_started)
        if RUN_DOWNLOAD:
            summary["download"] = _downloads(symbols, output_dir)
            _checkpoint(output_dir, summary, wall_started)
        if RUN_READ_AND_WRITE:
            summary["routes"] = _routes(C, symbols, output_dir, summary, wall_started)
        _COLLECTION_COMPLETED_PERF = time.perf_counter()
        summary["collection_completed_at"] = _now()
        summary["collection_wall_seconds"] = (
            _COLLECTION_COMPLETED_PERF - wall_started)
        _log("INFO", "COLLECTION_COMPLETE", "task={} run_label={} routes={} "
             "collection_wall_seconds={:.1f}s".format(TASK_KIND, RUN_LABEL,
             len(summary["routes"]), summary["collection_wall_seconds"]))
        _sample_resource(output_dir, "run_end")
        observation_started = time.perf_counter()
        summary["post_collection_handle_samples"] = (
            _post_collection_cooldown(output_dir))
        summary["post_collection_observation_seconds"] = (
            time.perf_counter() - observation_started)
        _log("INFO", "STAGE", "name=finalization state=START")
        _CALLS.sync()
        _RESOURCES.sync()
        summary["run_status"] = "PROTOTYPE_RUN_COMPLETE"
        summary["completed_at"] = _now()
        _finish_timing(wall_started, summary["collection_wall_seconds"],
                       summary["post_collection_observation_seconds"])
        _apply_handle_observation(summary)
        summary["timing"] = dict(_TIMING)
        summary["call_aggregates"] = _call_aggregates(summary)
        summary["resource_errors"] = list(_RESOURCE_ERRORS)
        summary["anomaly_counts"] = _anomaly_counts(summary)
        _metadata_json(os.path.join(output_dir, "summary.json"), summary)
        _metadata_text_atomic(os.path.join(output_dir, "PROTOTYPE_COMPLETE"),
                              "PROTOTYPE_RUN_COMPLETE")
        _log("INFO", "STAGE", "name=finalization state=DONE")
        _log_completion(summary, output_dir)
    except Exception as exc:
        try:
            _sample_resource(output_dir, "before_exception")
        except Exception:
            pass
        summary.update({"run_status": "FAILED", "completed_at": _now(),
                        "fatal_error": _error_summary(exc),
                        "fatal_traceback": traceback.format_exc()})
        _finish_timing(wall_started, summary.get("collection_wall_seconds"),
                       summary.get("post_collection_observation_seconds", 0.0))
        _apply_handle_observation(summary)
        summary["timing"] = dict(_TIMING)
        summary["call_aggregates"] = _call_aggregates(summary)
        summary["resource_errors"] = list(_RESOURCE_ERRORS)
        _metadata_json(os.path.join(output_dir, "summary.json"), summary)
        _CALLS.sync()
        _RESOURCES.sync()
        _log("ERROR", "FATAL", "error={}".format(_error_summary(exc)))
    finally:
        _CALLS.close()
        _RESOURCES.close()


def _downloads(symbols, output_dir):
    result = {"periods": {}, "final_failures": []}
    consecutive_failures = 0
    for contract_period, qmt_period in BASE_PERIODS:
        stats = _new_call_stats()
        period_started = time.perf_counter()
        _log("INFO", "STAGE", "name=base_download period={} state=START".format(
            contract_period))
        for symbol_index, symbol in enumerate(symbols, 1):
            context = _call_context("download", contract_period, qmt_period,
                                    None, None, symbol, None, None, None)
            def invoke():
                if USE_INCREMENTALLY_ARGUMENT:
                    return download_history_data(symbol, qmt_period,
                        TARGET_START_DATE, TARGET_END_DATE, incrementally=True)
                return download_history_data(symbol, qmt_period,
                    TARGET_START_DATE, TARGET_END_DATE)
            success, value, error = _retry(invoke, context, stats)
            del value
            if not success:
                consecutive_failures += 1
                result["final_failures"].append({"period": contract_period,
                    "symbol": symbol, "error": _error_summary(error)})
                if consecutive_failures >= _final_failure_limit():
                    _stop("download final failure limit reached")
            else:
                consecutive_failures = 0
            if (symbol_index % DOWNLOAD_PROGRESS_EVERY_SYMBOLS == 0 or
                    symbol_index == len(symbols)):
                elapsed = time.perf_counter() - period_started
                _log("INFO", "DOWNLOAD_PROGRESS",
                    "period={} completed={}/{} percentage={:.2f}% elapsed={:.1f}s "
                    "average_rate={:.2f}_symbols_per_s recovered_retries={} "
                    "final_failures={}".format(contract_period, symbol_index,
                    len(symbols), 100.0 * symbol_index / len(symbols), elapsed,
                    symbol_index / elapsed if elapsed else 0.0,
                    stats["recovered_retry_successes"], stats["final_failures"]))
        result["periods"][contract_period] = stats
        _log("INFO", "STAGE", "name=base_download period={} state=DONE "
             "elapsed={:.1f}s recovered_retries={} final_failures={}".format(
             contract_period, time.perf_counter() - period_started,
             stats["recovered_retry_successes"], stats["final_failures"]))
        _sample_resource(output_dir, "after_base_download", period=contract_period)
        _CALLS.sync()
    return result


def _routes(C, symbols, output_dir, summary, wall_started):
    routes = []
    consecutive_failures = 0
    for contract_period, qmt_period in ROUTES:
        for adjustment, qmt_adjustment in ADJUSTMENTS:
            route = {"period": contract_period, "qmt_period": qmt_period,
                "adjustment": adjustment, "qmt_adjustment": qmt_adjustment,
                "batches": [], "columns": [], "rows": 0, "bytes": 0,
                "nonempty_symbols": 0, "empty_symbols": [],
                "missing_symbols": [], "final_failures": [],
                "call_stats": _new_call_stats()}
            route_fields = None
            batches = list(_batches(symbols, READ_BATCH_SIZE))
            route_started = time.perf_counter()
            symbols_completed = 0
            _log("INFO", "STAGE", "name=read_route period={} adjustment={} "
                 "state=START batches={} symbols={}".format(contract_period,
                 adjustment, len(batches), len(symbols)))
            for batch_index, batch in enumerate(batches, 1):
                symbols_completed += len(batch)
                batch_hash = _symbol_hash(batch)
                batch_id = "{}-{}-{:05d}".format(contract_period, adjustment,
                                                  batch_index)
                context = _call_context("read", contract_period, qmt_period,
                    adjustment, qmt_adjustment, None, batch_id, batch_index, batch)
                def invoke():
                    value = C.get_market_data_ex([], batch, period=qmt_period,
                        start_time=TARGET_START_DATE, end_time=TARGET_END_DATE,
                        count=-1, dividend_type=qmt_adjustment,
                        fill_data=False, subscribe=False)
                    if not isinstance(value, dict):
                        raise TypeError("QMT result is not a dict")
                    return value
                success, data, error = _retry(invoke, context, route["call_stats"])
                if not success:
                    consecutive_failures += 1
                    route["final_failures"].append({"batch": batch_index,
                        "batch_symbol_count": len(batch),
                        "batch_symbol_sha256": batch_hash,
                        "error": _error_summary(error)})
                    if consecutive_failures >= _final_failure_limit():
                        _stop("read final failure limit reached")
                    _log_read_progress(route, batch_index, len(batches),
                        symbols_completed, len(symbols), route_started,
                        wall_started, batch_index == len(batches), None)
                    continue
                consecutive_failures = 0
                exports, fields, empty, missing, rows = _prepare_batch(data, batch)
                if fields:
                    if route_fields is None:
                        route_fields = fields
                    elif route_fields != fields:
                        raise RuntimeError("QMT fields changed inside one route")
                filename = None
                file_bytes = 0
                file_hash = None
                serialize_seconds = 0.0
                hash_seconds = 0.0
                if exports:
                    filename = "{}_{}_batch_{:05d}.csv".format(
                        contract_period, adjustment, batch_index)
                    path = os.path.join(output_dir, filename)
                    started = time.perf_counter()
                    combined = pd.concat(exports, ignore_index=True)
                    combined.to_csv(path, index=False, encoding="utf-8")
                    serialize_seconds = time.perf_counter() - started
                    _TIMING["serialize_seconds"] += serialize_seconds
                    started = time.perf_counter()
                    file_bytes = os.path.getsize(path)
                    file_hash = _sha256(path)
                    hash_seconds = time.perf_counter() - started
                    _TIMING["hash_seconds"] += hash_seconds
                    del combined
                route["rows"] += rows
                route["bytes"] += file_bytes
                route["nonempty_symbols"] += len(exports)
                route["empty_symbols"].extend(empty)
                route["missing_symbols"].extend(missing)
                sample = _sample_resource(output_dir, "route_batch",
                    period=contract_period, adjustment=adjustment,
                    batch_index=batch_index)
                route["batches"].append({"task_kind": TASK_KIND,
                    "period": contract_period, "qmt_period": qmt_period,
                    "adjustment": adjustment, "qmt_adjustment": qmt_adjustment,
                    "batch": batch_index, "input_symbol_count": len(batch),
                    "input_symbol_sha256": batch_hash,
                    "returned_symbol_count": len(data),
                    "nonempty_symbol_count": len(exports),
                    "empty_symbol_count": len(empty),
                    "missing_symbol_count": len(missing),
                    "empty_symbols": empty, "missing_symbols": missing,
                    "rows": rows, "fields": list(fields or ()), "file": filename,
                    "bytes": file_bytes, "sha256": file_hash,
                    "read_seconds": route["call_stats"]["last_logical_call_seconds"],
                    "serialize_seconds": serialize_seconds,
                    "hash_seconds": hash_seconds,
                    "resource_sample_at": sample["timestamp"]})
                _log_read_progress(route, batch_index, len(batches),
                    symbols_completed, len(symbols), route_started, wall_started,
                    batch_index == len(batches), sample)
                _enforce_batch_duration(
                    route["call_stats"]["last_logical_call_seconds"] +
                    serialize_seconds + hash_seconds)
                del exports
                del data
                gc.collect()
                _sample_resource(output_dir, "after_gc", period=contract_period,
                    adjustment=adjustment, batch_index=batch_index)
                _CALLS.sync()
                _RESOURCES.sync()
            route["columns"] = list(route_fields or ())
            _log("INFO", "STAGE", "name=read_route period={} adjustment={} "
                 "state=DONE elapsed={:.1f}s rows={} bytes={}".format(
                 contract_period, adjustment, time.perf_counter() - route_started,
                 route["rows"], route["bytes"]))
            routes.append(route)
            summary["routes"] = routes
            _checkpoint(output_dir, summary, wall_started)
    return routes


def _prepare_batch(data, batch):
    exports, empty, missing, rows, fields = [], [], [], 0, None
    for symbol in batch:
        if symbol not in data:
            missing.append(symbol)
            continue
        frame = data.get(symbol)
        if frame is None or not hasattr(frame, "columns"):
            missing.append(symbol)
            continue
        if len(frame) == 0:
            empty.append(symbol)
            continue
        exported = frame.copy()
        qmt_index = [str(value) for value in frame.index]
        if "qmt_symbol" in exported.columns:
            raise RuntimeError("QMT result already contains qmt_symbol")
        if "qmt_index" in exported.columns:
            if [str(value) for value in exported["qmt_index"]] != qmt_index:
                raise RuntimeError("qmt_index disagrees with DataFrame index")
        else:
            exported.insert(0, "qmt_index", qmt_index)
        exported.insert(0, "qmt_symbol", [symbol] * len(exported))
        exported = exported.reset_index(drop=True)
        current = tuple(str(value) for value in exported.columns)
        if fields is None:
            fields = current
        elif fields != current:
            raise RuntimeError("QMT fields changed inside one batch")
        exports.append(exported)
        rows += len(exported)
    return exports, fields, empty, missing, rows


def _retry(invoke, context, stats):
    logical_started = time.perf_counter()
    error = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        started_at = _now()
        started = time.perf_counter()
        try:
            value = invoke()
            duration = time.perf_counter() - started
            success = True
            error = None
        except Exception as exc:
            value = None
            duration = time.perf_counter() - started
            success = False
            error = exc
        retry_sleep = RETRY_DELAY_SECONDS if not success and attempt < MAX_ATTEMPTS else 0.0
        record = dict(context)
        record.update({"timestamp": _now(), "task_kind": TASK_KIND,
            "attempt": attempt, "is_retry": attempt > 1,
            "started_at": started_at, "duration_seconds": duration,
            "success": success,
            "error_type": None if success else type(error).__name__,
            "error_summary": None if success else _error_summary(error),
            "retry_sleep_seconds": retry_sleep})
        _metadata_jsonl(_CALLS, record)
        _record_attempt_timing(context["call_type"], attempt, duration, retry_sleep)
        if not success:
            event = "RETRY" if attempt < MAX_ATTEMPTS else "FINAL_FAILURE"
            level = "WARN" if attempt < MAX_ATTEMPTS else "ERROR"
            _log(level, event, "{} attempt={}/{} error={}".format(
                _context_text(context), attempt, MAX_ATTEMPTS,
                _error_summary(error)))
        if (RUN_SCOPE == "FULL_MARKET" and
                duration > float(STOP_THRESHOLDS["qmt_unresponsive_seconds"])):
            _stop("QMT call exceeded approved unresponsive threshold")
        stats["attempts"] += 1
        stats["first_attempt_successes" if success and attempt == 1
              else "first_attempt_failures" if attempt == 1
              else "retry_attempts"] += 1
        if success:
            if attempt > 1:
                stats["recovered_retry_successes"] += 1
            stats["last_logical_call_seconds"] = time.perf_counter() - logical_started
            return True, value, None
        if retry_sleep:
            stats["retry_wait_seconds"] += retry_sleep
            time.sleep(retry_sleep)
    stats["final_failures"] += 1
    stats["last_logical_call_seconds"] = time.perf_counter() - logical_started
    return False, None, error


def _call_context(call_type, contract_period, qmt_period, adjustment,
                  qmt_adjustment, symbol, batch_id, batch_index, batch):
    return {"call_type": call_type, "contract_period": contract_period,
        "qmt_period": qmt_period, "adjustment": adjustment,
        "qmt_adjustment": qmt_adjustment, "symbol": symbol,
        "batch_id": batch_id, "batch_index": batch_index,
        "batch_symbol_count": None if batch is None else len(batch),
        "batch_symbol_sha256": None if batch is None else _symbol_hash(batch),
        "batch_symbol_summary": None if batch is None else _symbol_summary(batch)}


def _record_attempt_timing(call_type, attempt, duration, retry_sleep):
    prefix = "download" if call_type == "download" else "read"
    bucket = "first_attempt_seconds" if attempt == 1 else "retry_attempt_seconds"
    _TIMING[prefix + "_" + bucket] += duration
    _TIMING[prefix + "_retry_sleep_seconds"] += retry_sleep


def _load_symbols(C):
    symbols, sources = [], []
    if UNIVERSE_SOURCE == "manual":
        values = list(MANUAL_SYMBOLS)
        symbols.extend(values)
        sources.append({"type": "manual", "count": len(values)})
    elif UNIVERSE_SOURCE == "sector":
        for sector in SECTOR_NAMES:
            values = list(C.get_stock_list_in_sector(sector) or [])
            if not values:
                raise RuntimeError("configured sector is empty: {!r}".format(sector))
            symbols.extend(values)
            sources.append({"type": "sector", "name": sector, "count": len(values)})
    unique = sorted(set(str(value).strip() for value in symbols if str(value).strip()))
    raw_count = len(unique)
    if SYMBOL_LIMIT:
        unique = unique[:SYMBOL_LIMIT]
    if not unique:
        raise RuntimeError("configured universe is empty")
    return unique, {"task_kind": TASK_KIND, "generated_at": _now(),
        "source": UNIVERSE_SOURCE, "sources": sources,
        "raw_unique_count": raw_count, "selected_count": len(unique),
        "sha256": _symbol_hash(unique), "symbols": unique}


def _validate_config():
    if CONFIRM != "I_UNDERSTAND_THIS_IS_A_QMT_LOAD_TEST":
        raise RuntimeError("CONFIRM is not armed")
    start = dt.datetime.strptime(TARGET_START_DATE, "%Y%m%d").date()
    end = dt.datetime.strptime(TARGET_END_DATE, "%Y%m%d").date()
    if start != end:
        raise ValueError("DAILY requires identical TARGET_START_DATE and TARGET_END_DATE")
    if end >= dt.date.today():
        raise ValueError("DAILY target must be an ended day")
    if len(ROUTES) * len(ADJUSTMENTS) != 18:
        raise ValueError("DAILY contract requires exactly 18 routes")
    if set(BASE_PERIODS) != {("1m", "1m"), ("5m", "5m"), ("1d", "1d")}:
        raise ValueError("DAILY base download contract changed")
    _validate_common_config("daily_", True,
        "historical_5216_symbols_24_routes_same_environment")
    if RUN_SCOPE == "FULL_MARKET":
        if RUN_LABEL != "daily_full_20260828_v2_final":
            raise RuntimeError("DAILY v2 final RUN_LABEL changed")
        if TARGET_START_DATE != "20260828" or TARGET_END_DATE != "20260828":
            raise RuntimeError("DAILY v2 final target date changed")
        if (RUN_DOWNLOAD is not True or RUN_READ_AND_WRITE is not True or
                USE_INCREMENTALLY_ARGUMENT is not False or MAX_ATTEMPTS != 2 or
                RETRY_DELAY_SECONDS != 1.0):
            raise RuntimeError("DAILY v2 final QMT load configuration changed")


def _validate_common_config(run_prefix, full_market_allowed, required_waiver):
    if UNIVERSE_SOURCE not in ("manual", "sector"):
        raise ValueError("UNIVERSE_SOURCE must be manual or sector")
    if SYMBOL_LIMIT < 0 or READ_BATCH_SIZE <= 0 or MAX_ATTEMPTS <= 0:
        raise ValueError("invalid scale or retry configuration")
    if RUN_SCOPE == "SMOKE_1":
        if SYMBOL_LIMIT != 1 or READ_BATCH_SIZE != 10 or ALLOW_FULL_MARKET:
            raise RuntimeError("SMOKE_1 requires limit=1, batch=10, full market disabled")
        if run_prefix + "0001_" not in RUN_LABEL:
            raise ValueError("SMOKE_1 RUN_LABEL must identify 0001")
    elif RUN_SCOPE == "FULL_MARKET":
        if not full_market_allowed:
            raise RuntimeError("FULL_MARKET waiver is not approved for this task")
        if not ALLOW_FULL_MARKET or FULL_MARKET_CONFIRM != FULL_MARKET_CONFIRM_REQUIRED:
            raise RuntimeError("FULL_MARKET requires explicit confirmation")
        if UNIVERSE_SOURCE != "sector" or SYMBOL_LIMIT != 0 or READ_BATCH_SIZE != 10:
            raise RuntimeError("FULL_MARKET requires sector source, limit=0, batch=10")
        if tuple(SECTOR_NAMES) != (u"\u6caa\u6df1A\u80a1", u"\u4eac\u5e02A\u80a1"):
            raise RuntimeError("FULL_MARKET requires both frozen sectors")
        if (EXPECTED_UNIVERSE_COUNT != 5555 or
                len(EXPECTED_UNIVERSE_SHA256) != 64 or
                any(value not in "0123456789abcdef"
                    for value in EXPECTED_UNIVERSE_SHA256.lower())):
            raise RuntimeError("FULL_MARKET frozen count or SHA256 is invalid")
        if SCALE_WAIVER_BASIS != required_waiver:
            raise RuntimeError("FULL_MARKET scale waiver basis is missing")
        if run_prefix + "full_" not in RUN_LABEL:
            raise ValueError("FULL_MARKET RUN_LABEL must identify full scope")
        _validate_full_market_thresholds()
        _validate_stability_acceptance()
    else:
        raise ValueError("RUN_SCOPE must be SMOKE_1 or FULL_MARKET")


def _validate_full_market_thresholds():
    expected = {"qmt_unresponsive_seconds": 120,
        "min_available_memory_bytes": 8 * 1024**3,
        "max_current_working_set_bytes": 4 * 1024**3,
        "max_peak_working_set_bytes": 6 * 1024**3,
        "max_process_handle_count": None,
        "min_disk_free_bytes": 100 * 1024**3,
        "max_consecutive_final_failures": 3,
        "max_batch_seconds": 60,
        "max_task_seconds": 8 * 60 * 60,
        "stop_on_resource_sampling_error": True,
        "stop_on_evidence_write_error": True}
    if STOP_THRESHOLDS_APPROVAL_STATUS != "APPROVED":
        raise RuntimeError("FULL_MARKET stop thresholds are pending approval")
    if STOP_THRESHOLDS != expected:
        raise RuntimeError("FULL_MARKET stop thresholds do not match DAILY v2")
    if PROCESS_HANDLE_POLICY != "OBSERVE_ONLY":
        raise RuntimeError("FULL_MARKET process handle policy is not approved")
    if HANDLE_POLICY_BASIS != (
            "v1_resource_stop_plus_repeat_unique_and_fixed_18_route_diagnostics"):
        raise RuntimeError("FULL_MARKET process handle policy basis changed")
    if POST_COLLECTION_COOLDOWN_OFFSETS_SECONDS != (
            0.0, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0):
        raise RuntimeError("FULL_MARKET handle cooldown schedule changed")


def _validate_stability_acceptance():
    expected = {
        "download_recovered_retry_rate_max": 0.005,
        "read_recovered_retry_rate_max": 0.005,
        "download_final_failures_required": 0,
        "read_final_failures_required": 0,
    }
    if (STABILITY_ACCEPTANCE_APPROVAL_STATUS != "APPROVED" or
            STABILITY_ACCEPTANCE != expected):
        raise RuntimeError("FULL_MARKET stability acceptance is not approved")


def _validate_actual_universe(universe):
    if RUN_SCOPE == "SMOKE_1":
        if universe.get("selected_count") != 1:
            raise RuntimeError("SMOKE_1 actual universe must contain one symbol")
        return
    sources = universe.get("sources") or []
    sector_sources = [value for value in sources if value.get("type") == "sector"]
    if len(sector_sources) != 2 or any(value.get("count", 0) <= 0
                                       for value in sector_sources):
        raise RuntimeError("FULL_MARKET requires two nonempty sector sources")
    if universe.get("selected_count") != EXPECTED_UNIVERSE_COUNT:
        raise RuntimeError("FULL_MARKET actual universe count does not match frozen count")
    if universe.get("sha256") != EXPECTED_UNIVERSE_SHA256:
        raise RuntimeError("FULL_MARKET actual universe SHA256 does not match frozen SHA256")


def _new_summary():
    return {"schema_version": 2, "prototype": True, "task_kind": TASK_KIND,
        "run_label": RUN_LABEL, "run_status": "RUNNING", "started_at": _now(),
        "target_start_date": TARGET_START_DATE, "target_end_date": TARGET_END_DATE,
        "contract": {"base_periods": [list(x) for x in BASE_PERIODS],
            "routes": [list(x) for x in ROUTES],
            "adjustments": [list(x) for x in ADJUSTMENTS], "fill_data": False,
            "subscribe": False, "count": -1,
            "source": "QMT get_market_data_ex; no aggregation or adjustment"},
        "config": {"universe_source": UNIVERSE_SOURCE,
            "sector_names": list(SECTOR_NAMES), "symbol_limit": SYMBOL_LIMIT,
            "read_batch_size": READ_BATCH_SIZE,
            "run_scope": RUN_SCOPE, "allow_full_market": ALLOW_FULL_MARKET,
            "full_market_confirmed": (
                FULL_MARKET_CONFIRM == FULL_MARKET_CONFIRM_REQUIRED
            ),
            "expected_universe_count": EXPECTED_UNIVERSE_COUNT,
            "expected_universe_sha256": EXPECTED_UNIVERSE_SHA256,
            "scale_waiver_basis": SCALE_WAIVER_BASIS,
            "process_handle_policy": PROCESS_HANDLE_POLICY,
            "handle_policy_basis": HANDLE_POLICY_BASIS,
            "stop_thresholds_approval_status": STOP_THRESHOLDS_APPROVAL_STATUS,
            "stop_thresholds": dict(STOP_THRESHOLDS),
            "stability_acceptance_approval_status": (
                STABILITY_ACCEPTANCE_APPROVAL_STATUS
            ),
            "stability_acceptance": dict(STABILITY_ACCEPTANCE),
            "run_download": RUN_DOWNLOAD,
            "run_read_and_write": RUN_READ_AND_WRITE,
            "use_incrementally_argument": USE_INCREMENTALLY_ARGUMENT,
            "max_attempts": MAX_ATTEMPTS,
            "retry_delay_seconds": RETRY_DELAY_SECONDS},
        "symbol_count": None, "universe": None, "download": None, "routes": [],
        "timing": None, "call_aggregates": None, "resource_errors": [],
        "collection_completed_at": None, "collection_wall_seconds": None,
        "post_collection_observation_seconds": None,
        "post_collection_handle_samples": [],
        "starting_process_handle_count": None,
        "max_process_handle_count_observed": None,
        "max_process_handle_timestamp": None,
        "max_process_handle_stage": None,
        "max_process_handle_period": None,
        "max_process_handle_adjustment": None,
        "max_process_handle_batch_index": None,
        "collection_end_process_handle_count": None,
        "post_collection_handle_count_60s": None,
        "handle_drop_from_peak_to_60s": None,
        "handle_drop_fraction_from_peak_to_60s": None,
        "handle_tail_trend": "INCONCLUSIVE"}


def _new_timing():
    return {"universe_seconds": 0.0,
        "download_first_attempt_seconds": 0.0,
        "download_retry_attempt_seconds": 0.0,
        "download_retry_sleep_seconds": 0.0,
        "read_first_attempt_seconds": 0.0, "read_retry_attempt_seconds": 0.0,
        "read_retry_sleep_seconds": 0.0, "serialize_seconds": 0.0,
        "hash_seconds": 0.0, "metadata_seconds": 0.0,
        "collection_wall_seconds": 0.0,
        "post_collection_observation_seconds": 0.0,
        "total_wall_seconds": 0.0, "wall_seconds": 0.0,
        "accounted_seconds": 0.0, "unaccounted_seconds": 0.0}


def _new_call_stats():
    return {"first_attempt_successes": 0, "first_attempt_failures": 0,
        "recovered_retry_successes": 0, "final_failures": 0,
        "attempts": 0, "retry_attempts": 0, "retry_wait_seconds": 0.0,
        "last_logical_call_seconds": 0.0}


def _call_aggregates(summary):
    result = {"download": _new_call_stats(), "read": _new_call_stats()}
    for stats in (summary.get("download") or {}).get("periods", {}).values():
        _merge_stats(result["download"], stats)
    for route in summary.get("routes", []):
        _merge_stats(result["read"], route.get("call_stats", {}))
    for stats in result.values():
        stats.pop("last_logical_call_seconds", None)
    return result


def _merge_stats(target, source):
    for key in ("first_attempt_successes", "first_attempt_failures",
                "recovered_retry_successes", "final_failures", "attempts",
                "retry_attempts", "retry_wait_seconds"):
        target[key] += source.get(key, 0)


def _anomaly_counts(summary):
    return {"download_final_failures": len(
                (summary.get("download") or {}).get("final_failures", [])),
        "read_final_failures": sum(len(x.get("final_failures", []))
                                   for x in summary.get("routes", [])),
        "empty_symbols": sum(len(x.get("empty_symbols", []))
                             for x in summary.get("routes", [])),
        "missing_symbols": sum(len(x.get("missing_symbols", []))
                               for x in summary.get("routes", []))}


def _finish_timing(wall_started, collection_wall_seconds=None,
                   post_collection_observation_seconds=0.0):
    total = time.perf_counter() - wall_started
    collection = total if collection_wall_seconds is None else collection_wall_seconds
    _TIMING["collection_wall_seconds"] = collection
    _TIMING["post_collection_observation_seconds"] = (
        post_collection_observation_seconds)
    _TIMING["total_wall_seconds"] = total
    _TIMING["wall_seconds"] = total
    excluded = {"collection_wall_seconds", "post_collection_observation_seconds",
        "total_wall_seconds", "wall_seconds", "accounted_seconds",
        "unaccounted_seconds"}
    _TIMING["accounted_seconds"] = sum(value for key, value in _TIMING.items()
                                              if key not in excluded)
    _TIMING["unaccounted_seconds"] = (_TIMING["wall_seconds"] -
                                        _TIMING["accounted_seconds"])


def _checkpoint(output_dir, summary, wall_started):
    summary["timing"] = dict(_TIMING)
    elapsed = time.perf_counter() - wall_started
    summary["timing"]["collection_wall_seconds"] = elapsed
    summary["timing"]["total_wall_seconds"] = elapsed
    summary["timing"]["wall_seconds"] = elapsed
    summary["call_aggregates"] = _call_aggregates(summary)
    summary["resource_errors"] = list(_RESOURCE_ERRORS)
    _apply_handle_observation(summary)
    _metadata_json(os.path.join(output_dir, "summary.json"), summary)


def _sample_resource(output_dir, stage, period=None, adjustment=None,
                     batch_index=None, offset_seconds=None):
    values, errors = _windows_resources()
    try:
        disk_free = int(shutil.disk_usage(output_dir).free)
    except Exception as exc:
        disk_free = None
        errors.append("disk_usage: {}".format(_error_summary(exc)))
    for error in errors:
        if error not in _RESOURCE_ERRORS:
            _RESOURCE_ERRORS.append(error)
    record = {"timestamp": _now(), "task_kind": TASK_KIND, "stage": stage,
        "period": period, "adjustment": adjustment, "batch_index": batch_index,
        "offset_seconds": offset_seconds,
        "current_working_set_bytes": values["current_working_set_bytes"],
        "peak_working_set_bytes": values["peak_working_set_bytes"],
        "process_handle_count": values["process_handle_count"],
        "available_memory_bytes": values["available_memory_bytes"],
        "disk_free_bytes": disk_free, "errors": errors}
    _metadata_jsonl(_RESOURCES, record)
    _observe_process_handle(record)
    if stage in ("run_start", "after_universe", "after_base_download",
                 "run_end", "before_exception"):
        _log_resource_record(record)
    _enforce_resource_thresholds(record)
    return record


def _new_handle_observation():
    return {"starting_process_handle_count": None,
        "max_process_handle_count_observed": None,
        "max_process_handle_timestamp": None,
        "max_process_handle_stage": None,
        "max_process_handle_period": None,
        "max_process_handle_adjustment": None,
        "max_process_handle_batch_index": None,
        "collection_end_process_handle_count": None}


def _observe_process_handle(record):
    if _HANDLE_OBSERVATION is None:
        return
    handles = record.get("process_handle_count")
    if handles is None:
        return
    if (record.get("stage") == "run_start" and
            _HANDLE_OBSERVATION["starting_process_handle_count"] is None):
        _HANDLE_OBSERVATION["starting_process_handle_count"] = handles
    maximum = _HANDLE_OBSERVATION["max_process_handle_count_observed"]
    if maximum is None or handles > maximum:
        _HANDLE_OBSERVATION.update({
            "max_process_handle_count_observed": handles,
            "max_process_handle_timestamp": record.get("timestamp"),
            "max_process_handle_stage": record.get("stage"),
            "max_process_handle_period": record.get("period"),
            "max_process_handle_adjustment": record.get("adjustment"),
            "max_process_handle_batch_index": record.get("batch_index")})
    if (record.get("stage") == "post_collection_cooldown" and
            record.get("offset_seconds") == 0.0):
        _HANDLE_OBSERVATION["collection_end_process_handle_count"] = handles


def _post_collection_cooldown(output_dir):
    samples = []
    started = time.perf_counter()
    for offset in POST_COLLECTION_COOLDOWN_OFFSETS_SECONDS:
        remaining = started + float(offset) - time.perf_counter()
        if remaining > 0:
            time.sleep(remaining)
        record = _sample_resource(output_dir, "post_collection_cooldown",
                                  offset_seconds=float(offset))
        sample = {"offset_seconds": float(offset),
            "process_handle_count": record["process_handle_count"],
            "current_working_set_bytes": record["current_working_set_bytes"],
            "available_memory_bytes": record["available_memory_bytes"],
            "timestamp": record["timestamp"]}
        samples.append(sample)
        _log("INFO", "HANDLE_COOLDOWN", "offset={}s handles={} peak={} "
             "current_working_set={} available_memory={}".format(
             offset, record["process_handle_count"],
             _HANDLE_OBSERVATION["max_process_handle_count_observed"],
             _format_bytes(record["current_working_set_bytes"]),
             _format_bytes(record["available_memory_bytes"])))
    return samples


def _apply_handle_observation(summary):
    if _HANDLE_OBSERVATION is None:
        return
    summary.update(_HANDLE_OBSERVATION)
    samples = summary.get("post_collection_handle_samples") or []
    at_60 = [value for value in samples
             if value.get("offset_seconds") == 60.0]
    count_60 = None if not at_60 else at_60[-1].get("process_handle_count")
    peak = summary.get("max_process_handle_count_observed")
    drop = None if peak is None or count_60 is None else peak - count_60
    fraction = None if drop is None or peak == 0 else drop / float(peak)
    summary["post_collection_handle_count_60s"] = count_60
    summary["handle_drop_from_peak_to_60s"] = drop
    summary["handle_drop_fraction_from_peak_to_60s"] = fraction
    summary["handle_tail_trend"] = _handle_tail_trend(samples)


def _handle_tail_trend(samples):
    values = [value.get("process_handle_count") for value in samples
              if value.get("process_handle_count") is not None]
    if len(values) < 2:
        return "INCONCLUSIVE"
    tolerance = max(5.0, abs(float(values[0])) * 0.01)
    change = float(values[-1]) - float(values[0])
    if change < -tolerance:
        return "DECREASING"
    if change > tolerance:
        return "INCREASING"
    return "STABLE"


def _windows_resources():
    values = {"current_working_set_bytes": None,
              "peak_working_set_bytes": None, "process_handle_count": None,
              "available_memory_bytes": None}
    if os.name != "nt" or not hasattr(ctypes, "windll"):
        return values, ["windows_process_api_unavailable"]
    errors = []
    try:
        class Counters(ctypes.Structure):
            _fields_ = [("cb", ctypes.c_ulong),
                ("PageFaultCount", ctypes.c_ulong),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("rest", ctypes.c_size_t * 6)]
        counters = Counters()
        counters.cb = ctypes.sizeof(counters)
        process = ctypes.windll.kernel32.GetCurrentProcess()
        if ctypes.windll.psapi.GetProcessMemoryInfo(
                process, ctypes.byref(counters), counters.cb):
            values["current_working_set_bytes"] = int(counters.WorkingSetSize)
            values["peak_working_set_bytes"] = int(counters.PeakWorkingSetSize)
        else:
            errors.append("GetProcessMemoryInfo_failed")
        count = ctypes.c_ulong()
        if ctypes.windll.kernel32.GetProcessHandleCount(process, ctypes.byref(count)):
            values["process_handle_count"] = int(count.value)
        else:
            errors.append("GetProcessHandleCount_failed")
        class MemoryStatus(ctypes.Structure):
            _fields_ = [("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong)]
        memory = MemoryStatus()
        memory.dwLength = ctypes.sizeof(memory)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(memory)):
            values["available_memory_bytes"] = int(memory.ullAvailPhys)
        else:
            errors.append("GlobalMemoryStatusEx_failed")
    except Exception as exc:
        errors.append("windows_process_api: {}".format(_error_summary(exc)))
    return values, errors


def _final_failure_limit():
    if RUN_SCOPE == "FULL_MARKET":
        return int(STOP_THRESHOLDS["max_consecutive_final_failures"])
    return ABORT_AFTER_FINAL_FAILURES


def _enforce_batch_duration(seconds):
    if (RUN_SCOPE == "FULL_MARKET" and
            seconds > float(STOP_THRESHOLDS["max_batch_seconds"])):
        _stop("batch exceeded approved duration threshold")


def _enforce_resource_thresholds(record):
    if RUN_SCOPE != "FULL_MARKET":
        return
    if record["errors"] and STOP_THRESHOLDS["stop_on_resource_sampling_error"]:
        _stop("resource sampling failed: {}".format(record["errors"]))
    if record["process_handle_count"] is None:
        _stop("required observed resource metric unavailable: process_handle_count")
    checks = (
        ("available_memory_bytes", "min_available_memory_bytes", "min"),
        ("current_working_set_bytes", "max_current_working_set_bytes", "max"),
        ("peak_working_set_bytes", "max_peak_working_set_bytes", "max"),
        ("disk_free_bytes", "min_disk_free_bytes", "min"),
    )
    for field, threshold_name, direction in checks:
        actual = record[field]
        if actual is None:
            _stop("required resource metric unavailable: " + field)
        threshold = float(STOP_THRESHOLDS[threshold_name])
        breached = actual < threshold if direction == "min" else actual > threshold
        if breached:
            _stop("resource threshold breached: " + field)
    if (_RUN_STARTED_PERF is not None and _COLLECTION_COMPLETED_PERF is None and
            time.perf_counter() - _RUN_STARTED_PERF >
            float(STOP_THRESHOLDS["max_task_seconds"])):
        _stop("task exceeded approved duration threshold")


def _log(level, event, message):
    print("[qmt-feasibility][{}][{}] {}".format(level, event, message))


def _log_start():
    expected = EXPECTED_UNIVERSE_COUNT if RUN_SCOPE == "FULL_MARKET" else "NA"
    _log("INFO", "START", "task={} run_label={} run_scope={} target={}:{} "
         "expected_universe_count={} read_batch_size={} route_count={}".format(
         TASK_KIND, RUN_LABEL, RUN_SCOPE, TARGET_START_DATE, TARGET_END_DATE,
         expected, READ_BATCH_SIZE, len(ROUTES) * len(ADJUSTMENTS)))


def _log_read_progress(route, batch_index, batch_total, symbols_completed,
                       symbol_total, route_started, wall_started, complete,
                       resource_sample):
    if batch_index % READ_PROGRESS_EVERY_BATCHES != 0 and not complete:
        return
    elapsed = time.perf_counter() - route_started
    total_elapsed = time.perf_counter() - wall_started
    suffix = " rows={} bytes={}".format(route["rows"], route["bytes"]) if complete else ""
    _log("INFO", "READ_PROGRESS", "period={} adjustment={} batches={}/{} "
         "symbols={}/{} percentage={:.2f}% route_elapsed={:.1f}s "
         "total_elapsed={:.1f}s recovered_retries={} final_failures={}{}".format(
         route["period"], route["adjustment"], batch_index, batch_total,
         symbols_completed, symbol_total, 100.0 * symbols_completed / symbol_total,
         elapsed, total_elapsed, route["call_stats"]["recovered_retry_successes"],
         route["call_stats"]["final_failures"], suffix))
    if (resource_sample is not None and
            (batch_index % RESOURCE_PROGRESS_EVERY_READ_BATCHES == 0 or complete)):
        _log_resource_record(resource_sample)


def _log_resource_record(record):
    near = []
    if RUN_SCOPE == "FULL_MARKET":
        checks = (("available_memory_bytes", "min_available_memory_bytes", "min"),
            ("current_working_set_bytes", "max_current_working_set_bytes", "max"),
            ("peak_working_set_bytes", "max_peak_working_set_bytes", "max"),
            ("disk_free_bytes", "min_disk_free_bytes", "min"))
        for field, threshold_name, direction in checks:
            actual = record.get(field)
            threshold = float(STOP_THRESHOLDS[threshold_name])
            if actual is not None:
                approaching = (actual <= threshold / RESOURCE_WARNING_FRACTION
                    if direction == "min" else
                    actual >= threshold * RESOURCE_WARNING_FRACTION)
                if approaching:
                    near.append(field)
    level = "WARN" if near else "INFO"
    _log(level, "RESOURCE", "stage={} available_memory={} current_working_set={} "
         "peak_working_set={} handles={} disk_free={} near_threshold={}".format(
         record["stage"], _format_bytes(record["available_memory_bytes"]),
         _format_bytes(record["current_working_set_bytes"]),
         _format_bytes(record["peak_working_set_bytes"]),
         record["process_handle_count"], _format_bytes(record["disk_free_bytes"]),
         ",".join(near) if near else "none"))


def _log_completion(summary, output_dir):
    calls = summary["call_aggregates"]
    recovered = sum(calls[kind]["recovered_retry_successes"]
                    for kind in ("download", "read"))
    failures = sum(calls[kind]["final_failures"]
                   for kind in ("download", "read"))
    _log("INFO", "COMPLETION", "task={} run_label={} total_symbols={} "
         "completed_routes={} collection_wall_time={:.1f}s "
         "post_collection_observation={:.1f}s total_wall_time={:.1f}s "
         "max_handles={} handle_at_60s={} recovered_retries={} "
         "final_failures={} output_directory={} note=run_complete_!=_validation_pass".format(
         TASK_KIND, RUN_LABEL, summary["symbol_count"], len(summary["routes"]),
         summary["timing"]["collection_wall_seconds"],
         summary["timing"]["post_collection_observation_seconds"],
         summary["timing"]["total_wall_seconds"],
         summary["max_process_handle_count_observed"],
         summary["post_collection_handle_count_60s"], recovered, failures,
         output_dir))


def _context_text(context):
    return "call_type={} period={} adjustment={} symbol={} batch={} batch_index={}".format(
        context.get("call_type"), context.get("contract_period"),
        context.get("adjustment"), context.get("symbol"),
        context.get("batch_id"), context.get("batch_index"))


def _format_bytes(value):
    return "NA" if value is None else "{:.2f}GiB".format(float(value) / 1024**3)


def _stop(reason):
    _log("STOP", "THRESHOLD", "reason={}".format(reason))
    raise RuntimeError(reason)


class _JsonlWriter(object):
    def __init__(self, path):
        self.handle = io.open(path, "a", encoding="utf-8")
    def append(self, value):
        self.handle.write(json.dumps(value, ensure_ascii=True, sort_keys=True) + "\n")
        self.handle.flush()
    def sync(self):
        self.handle.flush()
        os.fsync(self.handle.fileno())
    def close(self):
        if not self.handle.closed:
            self.handle.close()


def _metadata_jsonl(writer, value):
    started = time.perf_counter()
    writer.append(value)
    _TIMING["metadata_seconds"] += time.perf_counter() - started


def _metadata_json(path, value):
    started = time.perf_counter()
    temporary = path + ".tmp"
    with io.open(temporary, "w", encoding="utf-8") as handle:
        json.dump(value, handle, ensure_ascii=True, indent=2, sort_keys=True)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)
    _TIMING["metadata_seconds"] += time.perf_counter() - started


def _metadata_text_atomic(path, value):
    started = time.perf_counter()
    temporary = path + ".tmp"
    with io.open(temporary, "w", encoding="ascii") as handle:
        handle.write(value + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)
    _TIMING["metadata_seconds"] += time.perf_counter() - started


def _sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _symbol_hash(symbols):
    return hashlib.sha256(("\n".join(symbols) + "\n").encode("utf-8")).hexdigest()


def _symbol_summary(symbols):
    return symbols[:1] if len(symbols) <= 1 else [symbols[0], symbols[-1]]


def _batches(values, size):
    for offset in range(0, len(values), size):
        yield values[offset:offset + size]


def _error_summary(exc):
    return ("{}: {}".format(type(exc).__name__, exc)
            .replace("\r", " ").replace("\n", " ")[:500])


def _now():
    return dt.datetime.now().strftime("%Y-%m-%dT%H:%M:%S.%f")
