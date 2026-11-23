#coding:gbk
"""Disposable one-shot QMT get_market_data_ex handle-growth diagnostic."""
from __future__ import print_function

import ctypes
import gc
import hashlib
import io
import json
import os
import time
import traceback


TASK_KIND = "HANDLE_DIAGNOSTIC"
CONFIRM = "I_UNDERSTAND_THIS_IS_A_QMT_HANDLE_DIAGNOSTIC"
RUN_LABEL = "handle_diag_1m_none_20260828_v1"
TARGET_START_DATE = "20260828"
TARGET_END_DATE = "20260828"
RUN_DOWNLOAD = False
PERIOD = "1m"
ADJUSTMENT = "none"
SECTOR_NAMES = (u"\u6caa\u6df1A\u80a1", u"\u4eac\u5e02A\u80a1")
EXPECTED_UNIVERSE_COUNT = 5555
EXPECTED_UNIVERSE_SHA256 = (
    "fe992c75110fcc17f6afdf2c8c26ce73637af4044b97692d7733378c4c98d974"
)
BATCH_SIZE = 10
REPEAT_CALLS = 100
UNIQUE_MAX_BATCHES = 150
AFTER_WAIT_SECONDS = 0.5
REPEAT_PROGRESS_EVERY_CALLS = 10
UNIQUE_PROGRESS_EVERY_BATCHES = 10
EARLY_REPRO_MIN_UNIQUE_BATCHES = 20
EARLY_REPRO_MIN_HANDLE_SLOPE = 20.0
EARLY_REPRO_MIN_CUMULATIVE_DELTA = 400
DIAGNOSTIC_MAX_HANDLE_COUNT = 7500
DIAGNOSTIC_MIN_AVAILABLE_MEMORY_BYTES = 10 * 1024**3
DIAGNOSTIC_MAX_CURRENT_WORKING_SET_BYTES = 4 * 1024**3
OUTPUT_ROOT = (r"D:\projects\pro\data-platform\artifacts\historical"
               r"\qmt_kline\evidence\prototypes\handle_growth_diagnostic")

_RAN = False


class DiagnosticStop(Exception):
    pass


def init(C):
    print("[HANDLE_DIAG][INIT] waiting_for_after_init=true")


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
    writer = _JsonlWriter(os.path.join(output_dir, "diagnostic.jsonl"))
    started = time.perf_counter()
    records = {"REPEAT": [], "UNIQUE": []}
    status = "RUNNING"
    stop_reason = None
    fatal_error = None
    fatal_traceback = None
    universe = None
    try:
        _log("START", "run_label={} target={}:{} period={} adjustment={} "
             "run_download={} batch_size={} repeat_calls={} unique_max_batches={}".format(
             RUN_LABEL, TARGET_START_DATE, TARGET_END_DATE, PERIOD, ADJUSTMENT,
             RUN_DOWNLOAD, BATCH_SIZE, REPEAT_CALLS, UNIQUE_MAX_BATCHES))
        symbols, universe = _load_frozen_universe(C)
        _log("UNIVERSE", "count={} sha256={} source=sector gate=PASS".format(
             len(symbols), universe["sha256"]))
        fixed_batch = symbols[:BATCH_SIZE]
        unique_batches = list(_batches(
            symbols[BATCH_SIZE:BATCH_SIZE + UNIQUE_MAX_BATCHES * BATCH_SIZE],
            BATCH_SIZE))
        _log("STAGE", "name=REPEAT state=START calls={} symbols={}".format(
             REPEAT_CALLS, len(fixed_batch)))
        for call_index in range(1, REPEAT_CALLS + 1):
            record = _diagnostic_call(C, "REPEAT", call_index, REPEAT_CALLS,
                                      fixed_batch, BATCH_SIZE, writer)
            records["REPEAT"].append(record)
            if (call_index % REPEAT_PROGRESS_EVERY_CALLS == 0 or
                    call_index == REPEAT_CALLS):
                _log_progress("REPEAT", record, call_index, REPEAT_CALLS,
                              record["cumulative_unique_symbol_count"])
            _check_diagnostic_safety(record)
        _log("STAGE", "name=REPEAT state=DONE calls={}".format(
             len(records["REPEAT"])))
        _log("STAGE", "name=UNIQUE state=START batches={} batch_size={}".format(
             len(unique_batches), BATCH_SIZE))
        for batch_index, batch in enumerate(unique_batches, 1):
            record = _diagnostic_call(C, "UNIQUE", batch_index,
                                      len(unique_batches), batch,
                                      BATCH_SIZE + batch_index * BATCH_SIZE,
                                      writer)
            records["UNIQUE"].append(record)
            if (batch_index % UNIQUE_PROGRESS_EVERY_BATCHES == 0 or
                    batch_index == len(unique_batches)):
                _log_progress("UNIQUE", record, batch_index, len(unique_batches),
                              record["cumulative_unique_symbol_count"])
            _check_diagnostic_safety(record)
            if _clear_unique_growth_reproduced(records["UNIQUE"]):
                stop_reason = "clear_unique_batch_handle_growth_reproduced"
                _log("EARLY_COMPLETE", "stage=UNIQUE reason={} batches={}".format(
                     stop_reason, batch_index))
                break
        _log("STAGE", "name=UNIQUE state=DONE batches={}".format(
             len(records["UNIQUE"])))
        status = "DIAGNOSTIC_COMPLETE"
    except DiagnosticStop as exc:
        status = "SAFETY_STOP"
        stop_reason = str(exc)
        _log("STOP", "reason={}".format(stop_reason))
    except Exception as exc:
        status = "FAILED"
        fatal_error = _error_summary(exc)
        fatal_traceback = traceback.format_exc()
        _log("ERROR", "fatal={}".format(fatal_error))
    finally:
        writer.sync()
        writer.close()
        summary = _build_summary(status, stop_reason, fatal_error,
                                 fatal_traceback, universe, records,
                                 time.perf_counter() - started)
        _atomic_json(os.path.join(output_dir, "summary.json"), summary)
        _log("COMPLETION", "status={} repeat_calls={} unique_batches={} "
             "wall_seconds={:.1f} output_directory={}".format(status,
             len(records["REPEAT"]), len(records["UNIQUE"]),
             summary["wall_seconds"], output_dir))


def _validate_config():
    if CONFIRM != "I_UNDERSTAND_THIS_IS_A_QMT_HANDLE_DIAGNOSTIC":
        raise RuntimeError("diagnostic CONFIRM is not armed")
    if RUN_DOWNLOAD is not False:
        raise RuntimeError("diagnostic must not download history")
    if PERIOD != "1m" or ADJUSTMENT != "none":
        raise RuntimeError("diagnostic is fixed to 1m/none")
    if BATCH_SIZE != 10 or REPEAT_CALLS <= 0 or UNIQUE_MAX_BATCHES <= 0:
        raise RuntimeError("invalid diagnostic scale")
    if EXPECTED_UNIVERSE_COUNT != 5555:
        raise RuntimeError("frozen universe count changed")
    if len(EXPECTED_UNIVERSE_SHA256) != 64:
        raise RuntimeError("frozen universe SHA256 is invalid")
    if any(value not in "0123456789abcdef"
           for value in EXPECTED_UNIVERSE_SHA256.lower()):
        raise RuntimeError("frozen universe SHA256 is invalid")


def _load_frozen_universe(C):
    symbols = []
    sources = []
    for sector in SECTOR_NAMES:
        values = list(C.get_stock_list_in_sector(sector) or [])
        if not values:
            raise RuntimeError("configured sector is empty: {!r}".format(sector))
        symbols.extend(values)
        sources.append({"name": sector, "count": len(values)})
    unique = sorted(set(str(value).strip() for value in symbols if str(value).strip()))
    digest = _symbol_hash(unique)
    if len(unique) != EXPECTED_UNIVERSE_COUNT:
        raise RuntimeError("actual universe count does not match frozen count")
    if digest != EXPECTED_UNIVERSE_SHA256:
        raise RuntimeError("actual universe SHA256 does not match frozen SHA256")
    return unique, {"count": len(unique), "sha256": digest, "sources": sources}


def _diagnostic_call(C, stage, call_index, call_total, batch,
                     cumulative_unique_count, writer):
    call_started = time.perf_counter()
    before = _resource_sample("before_get_market_data_ex")
    data = C.get_market_data_ex(
        [],
        batch,
        period="1m",
        start_time="20260828",
        end_time="20260828",
        count=-1,
        dividend_type="none",
        fill_data=False,
        subscribe=False,
    )
    after_call = _resource_sample("immediately_after_get_market_data_ex")
    inspection = _inspect_data(data, batch)
    after_inspection = _resource_sample("after_data_inspection")
    del data
    after_del = _resource_sample("after_del")
    gc.collect()
    after_gc = _resource_sample("after_gc")
    after_wait = None
    if AFTER_WAIT_SECONDS > 0:
        time.sleep(AFTER_WAIT_SECONDS)
        after_wait = _resource_sample("after_wait")
    final_sample = after_wait or after_gc
    record = {"stage": stage, "call_index": call_index,
        "call_total": call_total, "period": PERIOD, "adjustment": ADJUSTMENT,
        "batch_size": len(batch), "batch_symbol_sha256": _symbol_hash(batch),
        "unique_symbol_count": len(set(batch)),
        "cumulative_unique_symbol_count": cumulative_unique_count,
        "handles_before_call": before["process_handle_count"],
        "handles_after_call": after_call["process_handle_count"],
        "handles_after_inspection": after_inspection["process_handle_count"],
        "handles_after_del": after_del["process_handle_count"],
        "handles_after_gc": after_gc["process_handle_count"],
        "handles_after_wait": None if after_wait is None else
            after_wait["process_handle_count"],
        "handle_delta_call": _difference(after_call["process_handle_count"],
                                          before["process_handle_count"]),
        "handle_delta_gc": _difference(after_gc["process_handle_count"],
                                        before["process_handle_count"]),
        "current_working_set": final_sample["current_working_set_bytes"],
        "peak_working_set": final_sample["peak_working_set_bytes"],
        "available_memory": final_sample["available_memory_bytes"],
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
    columns = set()
    for symbol in batch:
        frame = data.get(symbol)
        if frame is None:
            continue
        returned += 1
        rows += len(frame)
        columns.update(str(value) for value in getattr(frame, "columns", ()))
    return {"returned_symbol_count": returned, "row_count": rows,
            "columns": sorted(columns)}


def _resource_sample(point):
    values = {"sample_point": point, "timestamp": _now(),
        "process_handle_count": None, "current_working_set_bytes": None,
        "peak_working_set_bytes": None, "available_memory_bytes": None,
        "errors": []}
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
        if ctypes.windll.kernel32.GetProcessHandleCount(process, ctypes.byref(count)):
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


def _check_diagnostic_safety(record):
    sample = record["samples"]["after_wait"] or record["samples"]["after_gc"]
    if sample["errors"]:
        raise DiagnosticStop("resource_sampling_failed: {}".format(sample["errors"]))
    if sample["process_handle_count"] >= DIAGNOSTIC_MAX_HANDLE_COUNT:
        raise DiagnosticStop("diagnostic_handle_limit_reached")
    if sample["available_memory_bytes"] < DIAGNOSTIC_MIN_AVAILABLE_MEMORY_BYTES:
        raise DiagnosticStop("diagnostic_available_memory_limit_reached")
    if (sample["current_working_set_bytes"] >
            DIAGNOSTIC_MAX_CURRENT_WORKING_SET_BYTES):
        raise DiagnosticStop("diagnostic_working_set_limit_reached")


def _clear_unique_growth_reproduced(records):
    if len(records) < EARLY_REPRO_MIN_UNIQUE_BATCHES:
        return False
    slope = _slope(records, "handles_after_gc")
    r_squared = _r_squared(records, "handles_after_gc")
    first = records[0]["handles_before_call"]
    last = records[-1]["handles_after_gc"]
    return (slope is not None and slope >= EARLY_REPRO_MIN_HANDLE_SLOPE and
            r_squared is not None and r_squared >= 0.90 and
            first is not None and last is not None and
            last - first >= EARLY_REPRO_MIN_CUMULATIVE_DELTA)


def _build_summary(status, stop_reason, fatal_error, fatal_traceback,
                   universe, records, wall_seconds):
    repeat = _stage_analysis(records["REPEAT"])
    unique = _stage_analysis(records["UNIQUE"])
    repeat_slope = repeat["handle_slope_per_call"]
    unique_slope = unique["handle_slope_per_call"]
    repeat_r_squared = repeat["handle_growth_r_squared"]
    unique_r_squared = unique["handle_growth_r_squared"]
    call_linear = None if repeat_slope is None else (
        repeat_slope >= 5.0 and repeat_r_squared is not None and
        repeat_r_squared >= 0.90)
    unique_linear = None if unique_slope is None else (
        unique_slope >= 5.0 and unique_r_squared is not None and
        unique_r_squared >= 0.90 and (repeat_slope is None or
                                unique_slope >= max(5.0, repeat_slope * 1.5)))
    return {"schema_version": 1, "prototype": True, "task_kind": TASK_KIND,
        "run_label": RUN_LABEL, "status": status, "stop_reason": stop_reason,
        "fatal_error": fatal_error, "fatal_traceback": fatal_traceback,
        "target_start_date": TARGET_START_DATE,
        "target_end_date": TARGET_END_DATE, "run_download": RUN_DOWNLOAD,
        "period": PERIOD, "adjustment": ADJUSTMENT, "batch_size": BATCH_SIZE,
        "universe": universe, "wall_seconds": wall_seconds,
        "repeat_calls_completed": len(records["REPEAT"]),
        "unique_batches_completed": len(records["UNIQUE"]),
        "repeated_same_batch_handle_slope": repeat_slope,
        "unique_batches_handle_slope": unique_slope,
        "handle_release_after_del": {"repeat": repeat["mean_release_after_del"],
                                     "unique": unique["mean_release_after_del"]},
        "handle_release_after_gc": {"repeat": repeat["mean_release_after_gc"],
                                    "unique": unique["mean_release_after_gc"]},
        "handle_release_after_wait": {"repeat": repeat["mean_release_after_wait"],
                                      "unique": unique["mean_release_after_wait"]},
        "approximately_linear_with_unique_symbols": unique_linear,
        "approximately_linear_with_call_count": call_linear,
        "analysis": {"repeat": repeat, "unique": unique},
        "diagnostic_safety": {"max_handle_count": DIAGNOSTIC_MAX_HANDLE_COUNT,
            "min_available_memory_bytes": DIAGNOSTIC_MIN_AVAILABLE_MEMORY_BYTES,
            "max_current_working_set_bytes":
                DIAGNOSTIC_MAX_CURRENT_WORKING_SET_BYTES},
        "note": "diagnostic result only; does not change feasibility GO status"}


def _stage_analysis(records):
    return {"record_count": len(records),
        "handle_slope_per_call": _slope(records, "handles_after_gc"),
        "handle_growth_r_squared": _r_squared(records, "handles_after_gc"),
        "mean_release_after_del": _mean_difference(
            records, "handles_after_inspection", "handles_after_del"),
        "mean_release_after_gc": _mean_difference(
            records, "handles_after_del", "handles_after_gc"),
        "mean_release_after_wait": _mean_difference(
            records, "handles_after_gc", "handles_after_wait")}


def _slope(records, field):
    points = [(float(value["call_index"]), float(value[field]))
              for value in records if value.get(field) is not None]
    if len(points) < 2:
        return None
    mean_x = sum(value[0] for value in points) / len(points)
    mean_y = sum(value[1] for value in points) / len(points)
    denominator = sum((value[0] - mean_x) ** 2 for value in points)
    if denominator == 0:
        return None
    return sum((x - mean_x) * (y - mean_y) for x, y in points) / denominator


def _r_squared(records, field):
    points = [(float(value["call_index"]), float(value[field]))
              for value in records if value.get(field) is not None]
    if len(points) < 2:
        return None
    slope = _slope(records, field)
    if slope is None:
        return None
    mean_x = sum(value[0] for value in points) / len(points)
    mean_y = sum(value[1] for value in points) / len(points)
    intercept = mean_y - slope * mean_x
    total = sum((y - mean_y) ** 2 for _x, y in points)
    residual = sum((y - (intercept + slope * x)) ** 2 for x, y in points)
    return 1.0 if total == 0 else 1.0 - residual / total


def _mean_difference(records, before_field, after_field):
    values = [_difference(value.get(before_field), value.get(after_field))
              for value in records]
    values = [value for value in values if value is not None]
    return None if not values else sum(values) / float(len(values))


def _difference(left, right):
    return None if left is None or right is None else left - right


def _log_progress(stage, record, completed, total, cumulative_unique):
    _log(stage, "call={}/{} unique_symbols={} before={} after_call={} "
         "after_gc={} after_wait={} delta_gc={} cumulative_delta={}".format(
         completed, total, cumulative_unique, record["handles_before_call"],
         record["handles_after_call"], record["handles_after_gc"],
         record["handles_after_wait"], record["handle_delta_gc"],
         _difference(record["handles_after_wait"] or record["handles_after_gc"],
                     record["handles_before_call"])))


def _log(event, message):
    print("[HANDLE_DIAG][{}] {}".format(event, message))


def _batches(values, size):
    for index in range(0, len(values), size):
        batch = values[index:index + size]
        if len(batch) == size:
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
        self.handle.write(json.dumps(value, ensure_ascii=True, sort_keys=True) + "\n")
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
