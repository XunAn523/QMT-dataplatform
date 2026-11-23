#coding:gbk
"""Disposable QMT fixed-symbol, 18-route handle-growth diagnostic."""
from __future__ import print_function

import ctypes
import gc
import hashlib
import io
import json
import os
import shutil
import time
import traceback


TASK_KIND = "HANDLE_ROUTE_DIAGNOSTIC"
CONFIRM = "I_UNDERSTAND_THIS_IS_A_QMT_HANDLE_ROUTE_DIAGNOSTIC"
RUN_LABEL = "handle_diag_routes_20260828_v1"
TARGET_START_DATE = "20260828"
TARGET_END_DATE = "20260828"
RUN_DOWNLOAD = False
SECTOR_NAMES = (u"\u6caa\u6df1A\u80a1", u"\u4eac\u5e02A\u80a1")
EXPECTED_UNIVERSE_COUNT = 5555
EXPECTED_UNIVERSE_SHA256 = (
    "fe992c75110fcc17f6afdf2c8c26ce73637af4044b97692d7733378c4c98d974"
)
FIXED_SYMBOL_COUNT = 40
BATCH_SIZE = 10
AFTER_WAIT_SECONDS = 0.5
AFTER_ROUTE_WAIT_SECONDS = 2.0
DIAGNOSTIC_MAX_HANDLE_COUNT = 7500
DIAGNOSTIC_MIN_AVAILABLE_MEMORY_BYTES = 10 * 1024**3
DIAGNOSTIC_MAX_CURRENT_WORKING_SET_BYTES = 4 * 1024**3
MATERIAL_ROUTE_DELTA_HANDLES = 20
NEAR_ZERO_ROUTE_DELTA_HANDLES = 5
MAJORITY_ROUTE_FRACTION = 0.60
OUTPUT_ROOT = (r"D:\projects\pro\data-platform\artifacts\historical"
               r"\qmt_kline\evidence\prototypes\handle_growth_routes")

PERIODS = (("1m", "1m"), ("5m", "5m"), ("15m", "15m"),
           ("30m", "30m"), ("1h", "1h"), ("1d", "1d"))
ADJUSTMENTS = (("none", "none"), ("qfq", "front"), ("hfq", "back"))
ROUTES = tuple((period, qmt_period, adjustment, qmt_adjustment)
               for period, qmt_period in PERIODS
               for adjustment, qmt_adjustment in ADJUSTMENTS)
EXPECTED_QMT_READ_LOGICAL_CALLS = 72

_RAN = False


class DiagnosticStop(Exception):
    def __init__(self, reason, trigger):
        Exception.__init__(self, reason)
        self.reason = reason
        self.trigger = trigger


def init(C):
    print("[HANDLE_ROUTE_DIAG][INIT] waiting_for_after_init=true")


def after_init(C):
    _run_once(C)


def handlebar(C):
    _run_once(C)


def _run_once(C):
    global _RAN
    if _RAN:
        return
    _RAN = True
    _validate_config()
    output_dir = os.path.join(OUTPUT_ROOT, RUN_LABEL)
    if os.path.exists(output_dir):
        raise RuntimeError("output exists; choose a new RUN_LABEL")
    os.makedirs(output_dir)
    writer = _JsonlWriter(os.path.join(output_dir, "diagnostic_routes.jsonl"))
    started = time.perf_counter()
    run_status = "RUNNING"
    stop_reason = None
    safety_trigger = None
    fatal_error = None
    fatal_traceback = None
    universe = None
    fixed_symbols = None
    route_stats = []
    batch_records = []
    starting_sample = None
    ending_sample = None
    active_route = None
    try:
        symbols, universe = _load_frozen_universe(C)
        fixed_symbols = symbols[:FIXED_SYMBOL_COUNT]
        fixed_sha = _symbol_hash(fixed_symbols)
        universe["fixed_symbols"] = list(fixed_symbols)
        universe["fixed_symbol_count"] = len(fixed_symbols)
        universe["fixed_symbol_sha256"] = fixed_sha
        starting_sample = _resource_sample("diagnostic_start", output_dir)
        _check_diagnostic_safety(starting_sample, None, None)
        _log("START", "task={} run_label={} target={}:{} run_download={} "
             "fixed_symbols={} batch_size={} batches_per_route={} routes={} "
             "expected_calls={} handles={}".format(TASK_KIND, RUN_LABEL,
             TARGET_START_DATE, TARGET_END_DATE, RUN_DOWNLOAD,
             FIXED_SYMBOL_COUNT, BATCH_SIZE, FIXED_SYMBOL_COUNT // BATCH_SIZE,
             len(ROUTES), EXPECTED_QMT_READ_LOGICAL_CALLS,
             starting_sample["process_handle_count"]))
        _log("UNIVERSE", "count={} sha256={} fixed_count={} fixed_sha256={} "
             "source=sector gate=PASS".format(len(symbols), universe["sha256"],
             len(fixed_symbols), fixed_sha))
        batches = list(_batches(fixed_symbols, BATCH_SIZE))
        for route_index, route in enumerate(ROUTES, 1):
            active_route = _route_identity(route_index, route)
            route_started = time.perf_counter()
            route_start = _resource_sample("route_start", output_dir)
            _check_diagnostic_safety(route_start, active_route, None)
            _log("ROUTE_START", "route={}/{} period={} adjustment={} "
                 "qmt_period={} qmt_adjustment={} batches={} handles={}".format(
                 route_index, len(ROUTES), active_route["period"],
                 active_route["adjustment"], active_route["qmt_period"],
                 active_route["qmt_adjustment"], len(batches),
                 route_start["process_handle_count"]))
            route_records = []
            route_inspections = []
            for batch_index, batch in enumerate(batches, 1):
                record = _diagnostic_call(
                    C, active_route, batch_index, len(batches), batch,
                    output_dir, writer)
                batch_records.append(record)
                route_records.append(record)
                route_inspections.append(record["inspection"])
                _log_batch(record)
                _check_diagnostic_safety(
                    record["samples"]["after_wait"], active_route, batch_index)
            route_end_immediate = _resource_sample(
                "route_end_immediate", output_dir)
            record = None
            batch = None
            route_records = None
            route_inspections = None
            gc.collect()
            route_end_after_gc = _resource_sample(
                "route_end_after_gc", output_dir)
            time.sleep(AFTER_ROUTE_WAIT_SECONDS)
            route_end_after_wait = _resource_sample(
                "route_end_after_wait", output_dir)
            stat = _build_route_stat(
                active_route, route_start, route_end_immediate,
                route_end_after_gc, route_end_after_wait,
                [value for value in batch_records
                 if value["route_index"] == route_index],
                time.perf_counter() - route_started)
            route_stats.append(stat)
            writer.append({"record_type": "route_summary", "route": stat})
            _log("ROUTE_DONE", "route={}/{} period={} adjustment={} "
                 "start={} end={} after_route_gc={} after_route_wait={} "
                 "delta_immediate={} delta_after_gc={} delta_after_wait={} "
                 "returned_symbols={} elapsed={:.3f}".format(
                 route_index, len(ROUTES), active_route["period"],
                 active_route["adjustment"], stat["handles_at_route_start"],
                 stat["handles_at_route_end_immediate"],
                 stat["handles_after_route_gc"],
                 stat["handles_after_route_wait"],
                 stat["route_handle_delta_immediate"],
                 stat["route_handle_delta_after_gc"],
                 stat["route_handle_delta_after_wait"],
                 stat["returned_symbol_count"], stat["elapsed_seconds"]))
            _check_diagnostic_safety(
                route_end_after_wait, active_route, "route_end")
        run_status = "DIAGNOSTIC_COMPLETE"
    except DiagnosticStop as exc:
        run_status = "SAFETY_STOPPED"
        stop_reason = exc.reason
        safety_trigger = exc.trigger
        _log("STOP", "reason={} route={} batch={} values={}".format(
             stop_reason, safety_trigger.get("route"),
             safety_trigger.get("batch_index"),
             json.dumps(safety_trigger.get("resource"), ensure_ascii=True,
                        sort_keys=True)))
    except Exception as exc:
        run_status = "FAILED"
        fatal_error = _error_summary(exc)
        fatal_traceback = traceback.format_exc()
        _log("ERROR", "fatal={} route={}".format(fatal_error, active_route))
    finally:
        try:
            ending_sample = _resource_sample("diagnostic_end", output_dir)
        except Exception as exc:
            ending_sample = {"sample_point": "diagnostic_end",
                "timestamp": _now(), "process_handle_count": None,
                "current_working_set_bytes": None,
                "peak_working_set_bytes": None,
                "available_memory_bytes": None, "disk_free_bytes": None,
                "errors": ["final_resource_sample: " + _error_summary(exc)]}
        writer.sync()
        writer.close()
        summary = _build_summary(
            run_status, stop_reason, safety_trigger, fatal_error,
            fatal_traceback, universe, fixed_symbols, route_stats,
            batch_records, starting_sample, ending_sample,
            time.perf_counter() - started)
        _atomic_json(os.path.join(output_dir, "summary.json"), summary)
        _log("COMPLETION", "status={} routes_completed={}/{} calls={}/{} "
             "wall_seconds={:.1f} output_directory={} note=diagnostic_only".format(
             run_status, len(route_stats), len(ROUTES), len(batch_records),
             EXPECTED_QMT_READ_LOGICAL_CALLS, summary["wall_seconds"],
             output_dir))


def _validate_config():
    if CONFIRM != "I_UNDERSTAND_THIS_IS_A_QMT_HANDLE_ROUTE_DIAGNOSTIC":
        raise RuntimeError("diagnostic CONFIRM is not armed")
    if RUN_DOWNLOAD is not False:
        raise RuntimeError("diagnostic must not download history")
    expected_routes = tuple((period, qmt_period, adjustment, qmt_adjustment)
                            for period, qmt_period in PERIODS
                            for adjustment, qmt_adjustment in ADJUSTMENTS)
    if ROUTES != expected_routes or len(ROUTES) != 18:
        raise RuntimeError("diagnostic routes changed")
    if FIXED_SYMBOL_COUNT != 40 or BATCH_SIZE != 10:
        raise RuntimeError("diagnostic fixed-symbol scale changed")
    actual_calls = len(ROUTES) * (FIXED_SYMBOL_COUNT // BATCH_SIZE)
    if actual_calls != EXPECTED_QMT_READ_LOGICAL_CALLS:
        raise RuntimeError("diagnostic expected call count changed")
    if EXPECTED_UNIVERSE_COUNT != 5555:
        raise RuntimeError("frozen universe count changed")
    if len(EXPECTED_UNIVERSE_SHA256) != 64:
        raise RuntimeError("frozen universe SHA256 is invalid")
    if any(value not in "0123456789abcdef"
           for value in EXPECTED_UNIVERSE_SHA256.lower()):
        raise RuntimeError("frozen universe SHA256 is invalid")
    if AFTER_WAIT_SECONDS < 0 or AFTER_ROUTE_WAIT_SECONDS < 0:
        raise RuntimeError("diagnostic wait must not be negative")


def _load_frozen_universe(C):
    symbols = []
    sources = []
    for sector in SECTOR_NAMES:
        values = list(C.get_stock_list_in_sector(sector) or [])
        if not values:
            raise RuntimeError("configured sector is empty: {!r}".format(sector))
        symbols.extend(values)
        sources.append({"name": sector, "count": len(values)})
    unique = sorted(set(str(value).strip() for value in symbols
                        if str(value).strip()))
    digest = _symbol_hash(unique)
    if len(unique) != EXPECTED_UNIVERSE_COUNT:
        raise RuntimeError("actual universe count does not match frozen count")
    if digest != EXPECTED_UNIVERSE_SHA256:
        raise RuntimeError("actual universe SHA256 does not match frozen SHA256")
    return unique, {"count": len(unique), "sha256": digest,
                    "source": "sector", "sources": sources}


def _diagnostic_call(C, route, batch_index, batch_total, batch,
                     output_dir, writer):
    call_started = time.perf_counter()
    before = _resource_sample("before_get_market_data_ex", output_dir)
    data = C.get_market_data_ex(
        [],
        batch,
        period=route["qmt_period"],
        start_time=TARGET_START_DATE,
        end_time=TARGET_END_DATE,
        count=-1,
        dividend_type=route["qmt_adjustment"],
        fill_data=False,
        subscribe=False,
    )
    after_call = _resource_sample(
        "immediately_after_get_market_data_ex", output_dir)
    inspection = _inspect_data(data, batch)
    after_inspection = _resource_sample("after_data_inspection", output_dir)
    del data
    after_del = _resource_sample("after_del", output_dir)
    gc.collect()
    after_gc = _resource_sample("after_gc", output_dir)
    time.sleep(AFTER_WAIT_SECONDS)
    after_wait = _resource_sample("after_wait", output_dir)
    record = {"record_type": "batch", "route_index": route["route_index"],
        "route_total": len(ROUTES), "period": route["period"],
        "adjustment": route["adjustment"],
        "qmt_period": route["qmt_period"],
        "qmt_adjustment": route["qmt_adjustment"],
        "batch_index": batch_index, "batch_total": batch_total,
        "batch_size": len(batch), "batch_symbols": list(batch),
        "batch_symbol_sha256": _symbol_hash(batch),
        "symbol_count": len(batch), "symbol_sha256": _symbol_hash(batch),
        "unique_symbol_count": len(set(batch)),
        "handles_before_call": before["process_handle_count"],
        "handles_after_call": after_call["process_handle_count"],
        "handles_after_inspection": after_inspection["process_handle_count"],
        "handles_after_del": after_del["process_handle_count"],
        "handles_after_gc": after_gc["process_handle_count"],
        "handles_after_wait": after_wait["process_handle_count"],
        "handle_delta_call": _difference(
            after_call["process_handle_count"], before["process_handle_count"]),
        "handle_delta_del": _difference(
            after_del["process_handle_count"], before["process_handle_count"]),
        "handle_delta_after_del": _difference(
            after_del["process_handle_count"], before["process_handle_count"]),
        "handle_delta_gc": _difference(
            after_gc["process_handle_count"], before["process_handle_count"]),
        "handle_delta_after_gc": _difference(
            after_gc["process_handle_count"], before["process_handle_count"]),
        "handle_delta_wait": _difference(
            after_wait["process_handle_count"], before["process_handle_count"]),
        "handle_delta_after_wait": _difference(
            after_wait["process_handle_count"], before["process_handle_count"]),
        "current_working_set": after_wait["current_working_set_bytes"],
        "peak_working_set": after_wait["peak_working_set_bytes"],
        "available_memory": after_wait["available_memory_bytes"],
        "disk_free": after_wait["disk_free_bytes"],
        "elapsed": time.perf_counter() - call_started,
        "after_wait_seconds": AFTER_WAIT_SECONDS,
        "inspection": inspection,
        "samples": {"before_get_market_data_ex": before,
            "immediately_after_get_market_data_ex": after_call,
            "after_data_inspection": after_inspection, "after_del": after_del,
            "after_gc": after_gc, "after_wait": after_wait}}
    writer.append(record)
    return record


def _inspect_data(data, batch):
    if not isinstance(data, dict):
        raise TypeError("QMT result is not a dict")
    returned = 0
    rows = 0
    frame_presence = []
    columns = set()
    for symbol in batch:
        frame = data.get(symbol)
        present = frame is not None
        frame_presence.append({"symbol": symbol, "present": present})
        if not present:
            continue
        returned += 1
        rows += len(frame)
        columns.update(str(value) for value in getattr(frame, "columns", ()))
    return {"returned_symbol_count": returned, "row_count": rows,
            "columns": sorted(columns), "frame_presence": frame_presence}


def _build_route_stat(route, start, end_immediate, end_gc, end_wait,
                      records, elapsed):
    samples = []
    for record in records:
        samples.extend(value for value in record["samples"].values()
                       if value is not None)
    samples.extend((start, end_immediate, end_gc, end_wait))
    return {"route_index": route["route_index"], "period": route["period"],
        "adjustment": route["adjustment"],
        "qmt_period": route["qmt_period"],
        "qmt_adjustment": route["qmt_adjustment"],
        "batch_count": len(records),
        "logical_call_count": len(records),
        "returned_symbol_count": sum(
            value["inspection"]["returned_symbol_count"] for value in records),
        "row_count": sum(value["inspection"]["row_count"] for value in records),
        "elapsed_seconds": elapsed,
        "total_elapsed": elapsed,
        "route_start": start, "route_end_immediate": end_immediate,
        "route_end_after_gc": end_gc, "route_end_after_wait": end_wait,
        "handles_at_route_start": start["process_handle_count"],
        "handles_at_route_end_immediate":
            end_immediate["process_handle_count"],
        "handles_after_route_gc": end_gc["process_handle_count"],
        "handles_after_route_wait": end_wait["process_handle_count"],
        "route_handle_delta_immediate": _difference(
            end_immediate["process_handle_count"], start["process_handle_count"]),
        "route_handle_delta_after_gc": _difference(
            end_gc["process_handle_count"], start["process_handle_count"]),
        "route_handle_delta_after_wait": _difference(
            end_wait["process_handle_count"], start["process_handle_count"]),
        "handle_release_after_route_gc": _difference(
            end_immediate["process_handle_count"], end_gc["process_handle_count"]),
        "handle_release_after_route_wait": _difference(
            end_gc["process_handle_count"], end_wait["process_handle_count"]),
        "max_current_working_set_bytes": _maximum(
            samples, "current_working_set_bytes"),
        "max_working_set": _maximum(samples, "current_working_set_bytes"),
        "max_peak_working_set_bytes": _maximum(
            samples, "peak_working_set_bytes"),
        "max_process_handle_count": _maximum(
            samples, "process_handle_count"),
        "min_available_memory_bytes": _minimum(
            samples, "available_memory_bytes"),
        "min_disk_free_bytes": _minimum(samples, "disk_free_bytes")}


def _resource_sample(point, output_dir):
    values = {"sample_point": point, "timestamp": _now(),
        "process_handle_count": None, "current_working_set_bytes": None,
        "peak_working_set_bytes": None, "available_memory_bytes": None,
        "disk_free_bytes": None, "errors": []}
    try:
        values["disk_free_bytes"] = int(shutil.disk_usage(output_dir).free)
    except Exception as exc:
        values["errors"].append("disk_usage: " + _error_summary(exc))
    if os.name != "nt" or not hasattr(ctypes, "windll"):
        values["errors"].append("windows_process_api_unavailable")
        return values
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
            values["errors"].append("GetProcessMemoryInfo_failed")
        count = ctypes.c_ulong()
        if ctypes.windll.kernel32.GetProcessHandleCount(process,
                                                       ctypes.byref(count)):
            values["process_handle_count"] = int(count.value)
        else:
            values["errors"].append("GetProcessHandleCount_failed")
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
            values["errors"].append("GlobalMemoryStatusEx_failed")
    except Exception as exc:
        values["errors"].append("windows_api: " + _error_summary(exc))
    return values


def _check_diagnostic_safety(sample, route, batch_index):
    trigger = {"route": route, "batch_index": batch_index,
               "resource": sample}
    if sample["errors"]:
        raise DiagnosticStop("resource_sampling_failed", trigger)
    if sample["process_handle_count"] >= DIAGNOSTIC_MAX_HANDLE_COUNT:
        raise DiagnosticStop("diagnostic_handle_limit_reached", trigger)
    if sample["available_memory_bytes"] < DIAGNOSTIC_MIN_AVAILABLE_MEMORY_BYTES:
        raise DiagnosticStop("diagnostic_available_memory_limit_reached", trigger)
    if (sample["current_working_set_bytes"] >
            DIAGNOSTIC_MAX_CURRENT_WORKING_SET_BYTES):
        raise DiagnosticStop("diagnostic_working_set_limit_reached", trigger)


def _build_summary(run_status, stop_reason, safety_trigger, fatal_error,
                   fatal_traceback, universe, fixed_symbols, route_stats,
                   batch_records, starting_sample, ending_sample, wall_seconds):
    analysis = _classify_route_pattern(route_stats, run_status)
    all_samples = []
    if starting_sample:
        all_samples.append(starting_sample)
    if ending_sample:
        all_samples.append(ending_sample)
    for record in batch_records:
        all_samples.extend(value for value in record["samples"].values()
                           if value is not None)
    return {"schema_version": 1, "prototype": True, "task_kind": TASK_KIND,
        "run_label": RUN_LABEL, "run_status": run_status,
        "stop_reason": stop_reason, "safety_trigger": safety_trigger,
        "fatal_error": fatal_error, "fatal_traceback": fatal_traceback,
        "target_start_date": TARGET_START_DATE,
        "target_end_date": TARGET_END_DATE, "run_download": RUN_DOWNLOAD,
        "universe": universe,
        "actual_universe_count": None if not universe else universe["count"],
        "actual_universe_sha256": None if not universe else universe["sha256"],
        "fixed_symbols": list(fixed_symbols or []),
        "fixed_symbol_count": len(fixed_symbols or []),
        "fixed_symbol_sha256": None if not fixed_symbols else
            _symbol_hash(fixed_symbols),
        "fixed_symbols_sha256": None if not fixed_symbols else
            _symbol_hash(fixed_symbols),
        "fixed_symbol_selection": "sorted_frozen_universe_first_40",
        "batch_size": BATCH_SIZE,
        "route_order": [_route_identity(index, route)
                        for index, route in enumerate(ROUTES, 1)],
        "route_count": len(ROUTES),
        "expected_qmt_read_logical_calls": EXPECTED_QMT_READ_LOGICAL_CALLS,
        "actual_qmt_read_logical_calls": len(batch_records),
        "routes_completed": len(route_stats), "route_stats": route_stats,
        "starting_handles": None if not starting_sample else
            starting_sample["process_handle_count"],
        "starting_handle_count": None if not starting_sample else
            starting_sample["process_handle_count"],
        "ending_handles": None if not ending_sample else
            ending_sample["process_handle_count"],
        "ending_handle_count": None if not ending_sample else
            ending_sample["process_handle_count"],
        "max_handles": _maximum(all_samples, "process_handle_count"),
        "maximum_handle_count": _maximum(all_samples, "process_handle_count"),
        "max_current_working_set_bytes": _maximum(
            all_samples, "current_working_set_bytes"),
        "max_peak_working_set_bytes": _maximum(
            all_samples, "peak_working_set_bytes"),
        "min_available_memory_bytes": _minimum(
            all_samples, "available_memory_bytes"),
        "min_disk_free_bytes": _minimum(all_samples, "disk_free_bytes"),
        "wall_seconds": wall_seconds,
        "baseline_route_handle_delta": analysis["baseline_route_handle_delta"],
        "same_symbols_additional_route_deltas":
            analysis["same_symbols_additional_route_deltas"],
        "period_group_deltas": analysis["period_group_deltas"],
        "adjustment_group_deltas": analysis["adjustment_group_deltas"],
        "median_route_handle_delta_after_baseline":
            analysis["median_route_handle_delta_after_baseline"],
        "max_route_handle_delta_after_baseline":
            analysis["max_route_handle_delta_after_baseline"],
        "handle_release_after_route_gc":
            analysis["handle_release_after_route_gc"],
        "handle_release_after_route_wait":
            analysis["handle_release_after_route_wait"],
        "classification": analysis["classification"],
        "diagnostic_classification": analysis["classification"],
        "classification_rules": analysis["classification_rules"],
        "diagnostic_safety": {"max_handle_count":
            DIAGNOSTIC_MAX_HANDLE_COUNT, "min_available_memory_bytes":
            DIAGNOSTIC_MIN_AVAILABLE_MEMORY_BYTES,
            "max_current_working_set_bytes":
            DIAGNOSTIC_MAX_CURRENT_WORKING_SET_BYTES},
        "outputs": ["diagnostic_routes.jsonl", "summary.json"],
        "console_is_machine_evidence": False,
        "note": "diagnostic pattern only; not leak confirmation and not GO evidence"}


def _classify_route_pattern(route_stats, run_status):
    rules = {"material_route_delta_handles": MATERIAL_ROUTE_DELTA_HANDLES,
        "near_zero_route_delta_handles": NEAR_ZERO_ROUTE_DELTA_HANDLES,
        "majority_route_fraction": MAJORITY_ROUTE_FRACTION,
        "meaning": "conservative pattern label only; not leak confirmation"}
    deltas = [value["route_handle_delta_after_wait"] for value in route_stats]
    baseline = None if not deltas else deltas[0]
    additional = [{"route_index": value["route_index"],
                   "period": value["period"],
                   "adjustment": value["adjustment"],
                   "delta": value["route_handle_delta_after_wait"]}
                  for value in route_stats[1:]]
    period_groups = _group_deltas(route_stats, "period")
    adjustment_groups = _group_deltas(route_stats, "adjustment")
    later = [value["delta"] for value in additional
             if value["delta"] is not None]
    classification = "MIXED_OR_INCONCLUSIVE"
    if run_status == "SAFETY_STOPPED":
        classification = "SAFETY_STOPPED"
    elif len(route_stats) == len(ROUTES) and len(later) == len(ROUTES) - 1:
        material = lambda value: value >= MATERIAL_ROUTE_DELTA_HANDLES
        near_zero = lambda value: abs(value) <= NEAR_ZERO_ROUTE_DELTA_HANDLES
        if baseline is not None and material(baseline) and all(
                near_zero(value) for value in later):
            classification = "SYMBOL_ONLY_LIKE"
        else:
            period_first = [value["delta"] for value in additional
                            if value["adjustment"] == "none"]
            period_later = [value["delta"] for value in additional
                            if value["adjustment"] != "none"]
            adjustment_first = [value["delta"] for value in additional
                                if value["period"] == "1m"]
            adjustment_later = [value["delta"] for value in additional
                                if value["period"] != "1m"]
            if (_majority(period_first, material) and
                    _majority(period_later, near_zero)):
                classification = "PERIOD_DIMENSION_RELATED"
            elif (_majority(adjustment_first, material) and
                  _majority(adjustment_later, near_zero)):
                classification = "ADJUSTMENT_DIMENSION_RELATED"
            elif _majority(later, material):
                classification = "ROUTE_DIMENSION_RELATED"
    return {"baseline_route_handle_delta": baseline,
        "same_symbols_additional_route_deltas": additional,
        "period_group_deltas": period_groups,
        "adjustment_group_deltas": adjustment_groups,
        "median_route_handle_delta_after_baseline": _median(later),
        "max_route_handle_delta_after_baseline": None if not later else max(later),
        "handle_release_after_route_gc": [
            value["handle_release_after_route_gc"] for value in route_stats],
        "handle_release_after_route_wait": [
            value["handle_release_after_route_wait"] for value in route_stats],
        "classification": classification, "classification_rules": rules}


def _group_deltas(route_stats, field):
    result = {}
    for value in route_stats:
        key = value[field]
        result.setdefault(key, []).append({
            "route_index": value["route_index"],
            "period": value["period"], "adjustment": value["adjustment"],
            "delta": value["route_handle_delta_after_wait"]})
    return result


def _majority(values, predicate):
    if not values:
        return False
    return (sum(1 for value in values if predicate(value)) /
            float(len(values))) >= MAJORITY_ROUTE_FRACTION


def _median(values):
    if not values:
        return None
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2.0


def _maximum(samples, field):
    values = [value.get(field) for value in samples
              if value is not None and value.get(field) is not None]
    return None if not values else max(values)


def _minimum(samples, field):
    values = [value.get(field) for value in samples
              if value is not None and value.get(field) is not None]
    return None if not values else min(values)


def _difference(left, right):
    return None if left is None or right is None else left - right


def _route_identity(index, route):
    return {"route_index": index, "period": route[0],
            "qmt_period": route[1], "adjustment": route[2],
            "qmt_adjustment": route[3]}


def _log_batch(record):
    _log("BATCH", "route={}/{} period={} adjustment={} batch={}/{} "
         "before={} after_call={} after_gc={} after_wait={} delta_wait={} "
         "returned_symbols={}".format(record["route_index"], len(ROUTES),
         record["period"], record["adjustment"], record["batch_index"],
         record["batch_total"], record["handles_before_call"],
         record["handles_after_call"], record["handles_after_gc"],
         record["handles_after_wait"], record["handle_delta_wait"],
         record["inspection"]["returned_symbol_count"]))


def _log(event, message):
    print("[HANDLE_ROUTE_DIAG][{}] {}".format(event, message))


def _batches(values, size):
    for index in range(0, len(values), size):
        batch = values[index:index + size]
        if len(batch) != size:
            raise RuntimeError("fixed symbol count is not divisible by batch size")
        yield batch


def _symbol_hash(symbols):
    return hashlib.sha256(("\n".join(symbols) + "\n").encode("utf-8")).hexdigest()


def _now():
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime())


def _error_summary(exc):
    return "{}: {}".format(type(exc).__name__, str(exc).replace("\n", " ")[:500])


class _JsonlWriter(object):
    def __init__(self, path):
        self.handle = io.open(path, "a", encoding="utf-8")

    def append(self, value):
        self.handle.write(json.dumps(value, ensure_ascii=True,
                                     sort_keys=True) + "\n")
        self.handle.flush()

    def sync(self):
        self.handle.flush()
        os.fsync(self.handle.fileno())

    def close(self):
        if not self.handle.closed:
            self.handle.close()


def _atomic_json(path, value):
    temporary = path + ".tmp"
    with io.open(temporary, "w", encoding="utf-8") as handle:
        json.dump(value, handle, ensure_ascii=True, indent=2, sort_keys=True)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)
