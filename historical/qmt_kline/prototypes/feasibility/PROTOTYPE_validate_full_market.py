#!/usr/bin/env python3
"""Offline validator for one disposable QMT feasibility run directory."""

from __future__ import annotations

import argparse
import calendar
import hashlib
import json
import os
from collections import Counter, defaultdict
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pandas as pd

REQUIRED_OUTPUTS = {"summary.json", "universe.json", "calls.jsonl",
                    "resources.jsonl", "PROTOTYPE_COMPLETE"}
REQUIRED_DATA_COLUMNS = {"qmt_symbol", "qmt_index", "open", "high", "low",
                         "close", "volume"}
REQUIRED_CALL_FIELDS = {"timestamp", "task_kind", "call_type",
    "contract_period", "qmt_period", "adjustment", "qmt_adjustment",
    "symbol", "batch_id", "batch_index", "batch_symbol_count",
    "batch_symbol_sha256", "batch_symbol_summary", "attempt", "is_retry",
    "started_at", "duration_seconds", "success", "error_type",
    "error_summary", "retry_sleep_seconds"}
REQUIRED_RESOURCE_FIELDS = {"timestamp", "task_kind", "stage", "period",
    "adjustment", "batch_index", "current_working_set_bytes",
    "peak_working_set_bytes", "process_handle_count", "available_memory_bytes",
    "disk_free_bytes", "errors"}
TASK_ROUTES = {
    "DAILY": ({"1m", "5m", "15m", "30m", "1h", "1d"}, 18,
              {"1m", "5m", "1d"}),
    "WEEKLY": ({"1w"}, 3, {"1d"}),
    "MONTHLY": ({"1mon"}, 3, {"1d"}),
}
ADJUSTMENTS = {"none", "qfq", "hfq"}
FULL_MARKET_SECTORS = {"沪深A股", "京市A股"}
DAILY_WAIVER = "historical_5216_symbols_24_routes_same_environment"
LEGAL_EMPTY_CLASSIFICATIONS = {"NOT_LISTED_YET", "DELISTED_BEFORE_PERIOD",
    "SUSPENDED_ENTIRE_PERIOD", "NO_TRADING_DUE_TO_CONFIRMED_STATUS"}
REQUIRED_THRESHOLD_NUMBERS = {"qmt_unresponsive_seconds",
    "min_available_memory_bytes", "max_current_working_set_bytes",
    "max_peak_working_set_bytes", "min_disk_free_bytes",
    "max_consecutive_final_failures",
    "max_batch_seconds", "max_task_seconds"}
DAILY_V2_STOP_THRESHOLDS = {"qmt_unresponsive_seconds": 120,
    "min_available_memory_bytes": 8 * 1024**3,
    "max_current_working_set_bytes": 4 * 1024**3,
    "max_peak_working_set_bytes": 6 * 1024**3,
    "max_process_handle_count": None,
    "min_disk_free_bytes": 100 * 1024**3,
    "max_consecutive_final_failures": 3, "max_batch_seconds": 60,
    "max_task_seconds": 8 * 60 * 60,
    "stop_on_resource_sampling_error": True,
    "stop_on_evidence_write_error": True}
DAILY_V2_HANDLE_POLICY = "OBSERVE_ONLY"
DAILY_V2_RUN_LABEL = "daily_full_20260828_v2_final"
DAILY_V2_HANDLE_POLICY_BASIS = (
    "v1_resource_stop_plus_repeat_unique_and_fixed_18_route_diagnostics")
DAILY_V2_COOLDOWN_OFFSETS = (0.0, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0)
TIMING_FIELDS = {"universe_seconds", "download_first_attempt_seconds",
    "download_retry_attempt_seconds", "download_retry_sleep_seconds",
    "read_first_attempt_seconds", "read_retry_attempt_seconds",
    "read_retry_sleep_seconds", "serialize_seconds", "hash_seconds",
    "metadata_seconds", "wall_seconds", "accounted_seconds",
    "unaccounted_seconds"}
DAILY_V2_TIMING_FIELDS = {"collection_wall_seconds",
    "post_collection_observation_seconds", "total_wall_seconds"}


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _atomic_json(path: Path, value: dict[str, Any]) -> None:
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2, sort_keys=True)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    records = []
    with path.open("r", encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, 1):
            if not line.strip():
                continue
            value = json.loads(line)
            if not isinstance(value, dict):
                raise ValueError(f"{path.name}:{line_number} is not an object")
            records.append(value)
    return records


def _check(report: dict[str, Any], name: str, passed: bool,
           details: Any = None, warning: bool = False) -> None:
    item = {"name": name, "passed": bool(passed)}
    if details is not None:
        item["details"] = details
    report["checks"].append(item)
    if not passed:
        target = report["warnings"] if warning else report["errors"]
        target.append({"check": name, "details": details})


def _base_report(root: Path) -> dict[str, Any]:
    return {"status": "VALIDATION_FAIL",
            "validated_at": datetime.now().isoformat(timespec="seconds"),
            "task_kind": None, "run_label": None, "root": str(root),
            "summary_sha256": None, "checks": [], "errors": [],
            "warnings": [], "stats": {}}


def validate_run(root: Path) -> dict[str, Any]:
    root = root.resolve()
    report = _base_report(root)
    output = root / "validation.json"
    try:
        _validate(root, report)
    except Exception as exc:
        report["errors"].append({"check": "validator_exception",
                                 "details": f"{type(exc).__name__}: {exc}"})
    report["status"] = "VALIDATION_PASS" if not report["errors"] else "VALIDATION_FAIL"
    _atomic_json(output, report)
    return report


def _validate(root: Path, report: dict[str, Any]) -> None:
    existing = {path.name for path in root.iterdir()} if root.is_dir() else set()
    _check(report, "required_output_files", REQUIRED_OUTPUTS <= existing,
           {"missing": sorted(REQUIRED_OUTPUTS - existing)})
    summary_path = root / "summary.json"
    if not summary_path.is_file():
        return
    report["summary_sha256"] = file_sha256(summary_path)
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    if summary.get("schema_version") != 2 or summary.get("task_kind") not in TASK_ROUTES:
        _check(report, "compatible_contract", False,
               "legacy/incompatible contract: schema_version=2 and task_kind required")
        return
    task = summary["task_kind"]
    report["task_kind"] = task
    report["run_label"] = summary.get("run_label")
    _check(report, "compatible_contract", True)
    _check(report, "run_complete_only", summary.get("run_status") ==
           "PROTOTYPE_RUN_COMPLETE" and
           (root / "PROTOTYPE_COMPLETE").read_text(encoding="ascii").strip() ==
           "PROTOTYPE_RUN_COMPLETE",
           "completion marker proves run end only; validation is separate")
    _validate_contract(summary, report)
    universe = _validate_universe(root, summary, report)
    _validate_scope(summary, universe, report)
    calls = _validate_calls(root, summary, report)
    resources = _validate_resources(root, summary, report)
    _validate_routes(root, summary, universe, report)
    report["stats"].update({"call_records": len(calls),
                            "resource_samples": len(resources),
                            "route_count": len(summary.get("routes", [])),
                            "symbol_count": len(universe)})


def _validate_contract(summary: dict[str, Any], report: dict[str, Any]) -> None:
    task = summary["task_kind"]
    allowed_periods, route_count, base_periods = TASK_ROUTES[task]
    routes = summary.get("routes", [])
    keys = {(route.get("period"), route.get("adjustment")) for route in routes}
    expected = {(period, adjustment) for period in allowed_periods
                for adjustment in ADJUSTMENTS}
    _check(report, "strict_route_set", len(routes) == route_count and keys == expected,
           {"expected": sorted(expected), "actual": sorted(keys)})
    declared_base = {value[0] for value in summary.get("contract", {})
                     .get("base_periods", []) if isinstance(value, list) and value}
    _check(report, "base_period_restriction", declared_base == base_periods,
           {"expected": sorted(base_periods), "actual": sorted(declared_base)})
    _check(report, "qmt_raw_contract", summary.get("contract", {}).get("count") == -1
           and summary.get("contract", {}).get("fill_data") is False
           and summary.get("contract", {}).get("subscribe") is False)
    timing = summary.get("timing") or {}
    timing_ok = TIMING_FIELDS <= set(timing) and all(
        isinstance(timing.get(key), (int, float)) for key in TIMING_FIELDS
    )
    _check(report, "split_timing_fields", timing_ok,
           {"missing": sorted(TIMING_FIELDS - set(timing))})
    if task == "DAILY" and (summary.get("config") or {}).get(
            "run_scope") == "FULL_MARKET":
        v2_timing_ok = (DAILY_V2_TIMING_FIELDS <= set(timing) and
            all(isinstance(timing.get(key), (int, float))
                for key in DAILY_V2_TIMING_FIELDS) and
            _number_equal(timing.get("wall_seconds"),
                          timing.get("total_wall_seconds")) and
            _number_equal(summary.get("collection_wall_seconds"),
                          timing.get("collection_wall_seconds")) and
            _number_equal(summary.get("post_collection_observation_seconds"),
                          timing.get("post_collection_observation_seconds")) and
            timing.get("collection_wall_seconds", -1) >= 0 and
            timing.get("post_collection_observation_seconds", -1) >= 60.0 and
            timing.get("total_wall_seconds", -1) >=
                timing.get("collection_wall_seconds", 0))
        _check(report, "daily_v2_timing_boundaries", v2_timing_ok,
               {"timing": timing,
                "collection_completed_at": summary.get("collection_completed_at")})
    start = datetime.strptime(summary["target_start_date"], "%Y%m%d").date()
    end = datetime.strptime(summary["target_end_date"], "%Y%m%d").date()
    valid = start == end if task == "DAILY" else start <= end
    if task == "WEEKLY":
        valid = valid and start.isocalendar()[:2] == end.isocalendar()[:2]
    if task == "MONTHLY":
        natural_end = date(end.year, end.month,
                           calendar.monthrange(end.year, end.month)[1])
        valid = (valid and start.day == 1 and end == natural_end and
                 (start.year, start.month) == (end.year, end.month))
    _check(report, "target_period_contract", valid,
           {"start": str(start), "end": str(end)})


def _validate_universe(root: Path, summary: dict[str, Any],
                       report: dict[str, Any]) -> list[str]:
    try:
        universe_file = json.loads((root / "universe.json").read_text("utf-8"))
        universe = universe_file["symbols"]
        digest = hashlib.sha256(("\n".join(universe) + "\n").encode()).hexdigest()
        passed = (universe_file == summary.get("universe") and
                  len(universe) == len(set(universe)) == summary.get("symbol_count") and
                  digest == universe_file.get("sha256"))
        _check(report, "universe_inventory", passed,
               {"count": len(universe), "sha256": digest})
        return universe
    except Exception as exc:
        _check(report, "universe_inventory", False,
               f"{type(exc).__name__}: {exc}")
        return []


def _validate_scope(summary: dict[str, Any], universe: list[str],
                    report: dict[str, Any]) -> None:
    config = summary.get("config") or {}
    scope = config.get("run_scope")
    prefix = summary["task_kind"].lower()
    if scope == "SMOKE_1":
        passed = (len(universe) == summary.get("symbol_count") == 1 and
                  config.get("symbol_limit") == 1 and
                  config.get("read_batch_size") == 10 and
                  config.get("allow_full_market") is False and
                  f"{prefix}_0001_" in str(summary.get("run_label")))
        _check(report, "smoke_scope", passed,
               {"symbol_count": len(universe), "config": config})
        return
    if scope != "FULL_MARKET":
        _check(report, "run_scope", False, {"actual": scope})
        return
    sources = (summary.get("universe") or {}).get("sources") or []
    sectors = {value.get("name"): value.get("count") for value in sources
               if value.get("type") == "sector"}
    expected_count = config.get("expected_universe_count")
    expected_sha = config.get("expected_universe_sha256")
    actual_sha = (summary.get("universe") or {}).get("sha256")
    thresholds = config.get("stop_thresholds") or {}
    numeric_thresholds_ok = (
        REQUIRED_THRESHOLD_NUMBERS <= set(thresholds) and
        all(isinstance(thresholds.get(key), (int, float)) and
            not isinstance(thresholds.get(key), bool) and thresholds[key] > 0
            for key in REQUIRED_THRESHOLD_NUMBERS)
    )
    threshold_flags_ok = (
        thresholds.get("stop_on_resource_sampling_error") is True and
        thresholds.get("stop_on_evidence_write_error") is True
    )
    no_pending = all(value not in ("", "PENDING_APPROVAL",
        "PENDING_APPROVAL_BEFORE_FULL_RUN") and
        "NOT_ENFORCED" not in str(value) for key, value in thresholds.items()
        if key != "max_process_handle_count")
    daily_v2_resource_contract = (
        thresholds == DAILY_V2_STOP_THRESHOLDS and
        config.get("process_handle_policy") == DAILY_V2_HANDLE_POLICY and
        config.get("handle_policy_basis") == DAILY_V2_HANDLE_POLICY_BASIS)
    stability = config.get("stability_acceptance") or {}
    stability_approved = (
        config.get("stability_acceptance_approval_status") == "APPROVED" and
        stability == {
            "download_recovered_retry_rate_max": 0.005,
            "read_recovered_retry_rate_max": 0.005,
            "download_final_failures_required": 0,
            "read_final_failures_required": 0,
        }
    )
    passed = (
        summary["task_kind"] == "DAILY" and
        config.get("universe_source") == "sector" and
        set(sectors) == FULL_MARKET_SECTORS and
        all(isinstance(sectors[name], int) and sectors[name] > 0
            for name in FULL_MARKET_SECTORS) and
        config.get("symbol_limit") == 0 and
        config.get("read_batch_size") == 10 and
        config.get("allow_full_market") is True and
        config.get("full_market_confirmed") is True and
        expected_count == 5555 and len(universe) == summary.get("symbol_count") ==
            expected_count and
        isinstance(expected_sha, str) and bool(expected_sha) and
        actual_sha == expected_sha and
        config.get("scale_waiver_basis") == DAILY_WAIVER and
        config.get("stop_thresholds_approval_status") == "APPROVED" and
        numeric_thresholds_ok and threshold_flags_ok and no_pending and
        daily_v2_resource_contract and
        stability_approved and
        summary.get("run_label") == DAILY_V2_RUN_LABEL
    )
    _check(report, "full_market_scope", passed, {
        "task_kind": summary["task_kind"], "sectors": sectors,
        "actual_count": len(universe), "expected_count": expected_count,
        "actual_sha256": actual_sha, "expected_sha256": expected_sha,
        "thresholds_approved": numeric_thresholds_ok and threshold_flags_ok and
            no_pending and daily_v2_resource_contract,
        "process_handle_policy": config.get("process_handle_policy"),
        "stability_acceptance_approved": stability_approved})


def _validate_calls(root: Path, summary: dict[str, Any],
                    report: dict[str, Any]) -> list[dict[str, Any]]:
    try:
        records = _read_jsonl(root / "calls.jsonl")
    except Exception as exc:
        _check(report, "calls_jsonl_parse", False, f"{type(exc).__name__}: {exc}")
        return []
    _check(report, "calls_jsonl_parse", True, {"count": len(records)})
    bad = [index for index, value in enumerate(records, 1)
           if not REQUIRED_CALL_FIELDS <= set(value)]
    _check(report, "call_fields", not bad, {"bad_records": bad[:20]})
    _check(report, "call_task_kind", all(value.get("task_kind") ==
           summary["task_kind"] for value in records))
    allowed_periods, _route_count, base_periods = TASK_ROUTES[summary["task_kind"]]
    call_contract_ok = all(
        (value.get("call_type") == "download"
         and value.get("contract_period") in base_periods
         and value.get("adjustment") is None)
        or (value.get("call_type") == "read"
            and value.get("contract_period") in allowed_periods
            and value.get("adjustment") in ADJUSTMENTS)
        for value in records
    )
    _check(report, "call_period_adjustment_contract", call_contract_ok)
    reconstructed = {"download": _call_counter(records, "download"),
                     "read": _call_counter(records, "read")}
    expected = summary.get("call_aggregates") or {}
    keys = ("first_attempt_successes", "first_attempt_failures",
            "recovered_retry_successes", "final_failures", "attempts",
            "retry_attempts", "retry_wait_seconds")
    same = all(_number_equal(reconstructed[kind].get(key),
                             expected.get(kind, {}).get(key))
               for kind in reconstructed for key in keys)
    _check(report, "call_aggregates_reconstruct", same,
           {"expected": expected, "actual": reconstructed})
    final_failures = {kind: reconstructed[kind]["final_failures"]
                      for kind in reconstructed}
    _check(report, "call_final_failures",
           all(value == 0 for value in final_failures.values()),
           final_failures)
    _validate_stability_acceptance(summary, reconstructed, report)
    return records


def _call_counter(records: list[dict[str, Any]], kind: str) -> dict[str, Any]:
    selected = [value for value in records if value.get("call_type") == kind]
    logical: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for value in selected:
        key = value.get("symbol") or value.get("batch_id")
        key = f"{value.get('contract_period')}/{value.get('adjustment')}/{key}"
        logical[key].append(value)
    first = [sorted(values, key=lambda x: x["attempt"])[0]
             for values in logical.values()]
    recovered = sum(any(v.get("success") for v in values[1:]) and
                    not values[0].get("success") for values in logical.values())
    final_failures = sum(not any(v.get("success") for v in values)
                         for values in logical.values())
    logical_calls = len(logical)
    return {"first_attempt_successes": sum(bool(v.get("success")) for v in first),
        "first_attempt_failures": sum(not bool(v.get("success")) for v in first),
        "recovered_retry_successes": recovered, "final_failures": final_failures,
        "logical_calls": logical_calls,
        "recovered_retry_rate": recovered / logical_calls if logical_calls else 0.0,
        "attempts": len(selected), "retry_attempts": sum(bool(v.get("is_retry"))
                                                            for v in selected),
        "retry_wait_seconds": sum(float(v.get("retry_sleep_seconds") or 0)
                                   for v in selected)}


def _validate_stability_acceptance(summary: dict[str, Any],
                                   reconstructed: dict[str, dict[str, Any]],
                                   report: dict[str, Any]) -> None:
    config = summary.get("config") or {}
    if config.get("run_scope") != "FULL_MARKET":
        return
    contract = config.get("stability_acceptance") or {}
    approved = config.get("stability_acceptance_approval_status") == "APPROVED"
    details = {}
    passed = approved
    for kind in ("download", "read"):
        rate = reconstructed[kind]["recovered_retry_rate"]
        threshold = contract.get(kind + "_recovered_retry_rate_max")
        required_final = contract.get(kind + "_final_failures_required")
        details[kind] = {"logical_calls": reconstructed[kind]["logical_calls"],
            "recovered_retry_successes": reconstructed[kind][
                "recovered_retry_successes"],
            "recovered_retry_rate": rate, "approved_rate_max": threshold,
            "final_failures": reconstructed[kind]["final_failures"],
            "required_final_failures": required_final}
        passed = (passed and isinstance(threshold, (int, float)) and
                  not isinstance(threshold, bool) and threshold == 0.005 and
                  rate <= threshold and required_final == 0 and
                  reconstructed[kind]["final_failures"] == required_final)
    report["stats"]["call_stability"] = details
    _check(report, "full_market_stability_acceptance", passed, details)


def _number_equal(left: Any, right: Any) -> bool:
    if left is None or right is None:
        return left == right
    return abs(float(left) - float(right)) < 1e-6


def _validate_resources(root: Path, summary: dict[str, Any],
                        report: dict[str, Any]) -> list[dict[str, Any]]:
    try:
        records = _read_jsonl(root / "resources.jsonl")
    except Exception as exc:
        _check(report, "resources_jsonl_parse", False,
               f"{type(exc).__name__}: {exc}")
        return []
    bad = [index for index, value in enumerate(records, 1)
           if not REQUIRED_RESOURCE_FIELDS <= set(value)]
    _check(report, "resource_fields", bool(records) and not bad,
           {"count": len(records), "bad_records": bad[:20]})
    stages = {value.get("stage") for value in records}
    required = {"run_start", "after_universe", "after_base_download",
                "route_batch", "after_gc", "run_end"}
    _check(report, "resource_stages", required <= stages,
           {"missing": sorted(required - stages)})
    null_api = any(value.get("current_working_set_bytes") is None or
                   value.get("peak_working_set_bytes") is None or
                   value.get("process_handle_count") is None or
                   value.get("available_memory_bytes") is None for value in records)
    _check(report, "windows_resource_values", not null_api,
           "null is allowed in the probe but blocks validation", warning=False)
    if (summary["task_kind"] == "DAILY" and
            (summary.get("config") or {}).get("run_scope") == "FULL_MARKET"):
        _validate_daily_v2_resources(summary, records, report)
    return records


def _validate_daily_v2_resources(summary: dict[str, Any],
                                 records: list[dict[str, Any]],
                                 report: dict[str, Any]) -> None:
    handles = [value.get("process_handle_count") for value in records
               if value.get("process_handle_count") is not None]
    maximum = max(handles) if handles else None
    peak_match = any(
        value.get("process_handle_count") == maximum and
        value.get("timestamp") == summary.get("max_process_handle_timestamp") and
        value.get("stage") == summary.get("max_process_handle_stage") and
        value.get("period") == summary.get("max_process_handle_period") and
        value.get("adjustment") == summary.get("max_process_handle_adjustment") and
        value.get("batch_index") == summary.get("max_process_handle_batch_index")
        for value in records)
    run_start = [value for value in records if value.get("stage") == "run_start"]
    cooldown = [value for value in records
                if value.get("stage") == "post_collection_cooldown"]
    offsets = tuple(value.get("offset_seconds") for value in cooldown)
    cooldown_summary = [{"offset_seconds": value.get("offset_seconds"),
        "process_handle_count": value.get("process_handle_count"),
        "current_working_set_bytes": value.get("current_working_set_bytes"),
        "available_memory_bytes": value.get("available_memory_bytes"),
        "timestamp": value.get("timestamp")} for value in cooldown]
    sample_60 = [value for value in cooldown
                 if value.get("offset_seconds") == 60.0]
    peak_ok = (bool(handles) and
        summary.get("max_process_handle_count_observed") == maximum and
        peak_match and bool(run_start) and
        summary.get("starting_process_handle_count") ==
            run_start[0].get("process_handle_count"))
    _check(report, "daily_v2_handle_peak_reconstruct", peak_ok,
           {"reconstructed_max": maximum,
            "summary_max": summary.get("max_process_handle_count_observed")})
    cooldown_ok = (
        offsets == DAILY_V2_COOLDOWN_OFFSETS and
        summary.get("post_collection_handle_samples") == cooldown_summary and
        bool(cooldown) and summary.get("collection_end_process_handle_count") ==
            cooldown[0].get("process_handle_count") and
        len(sample_60) == 1 and
        summary.get("post_collection_handle_count_60s") ==
            sample_60[0].get("process_handle_count"))
    _check(report, "daily_v2_handle_cooldown_evidence", cooldown_ok,
           {"expected_offsets": DAILY_V2_COOLDOWN_OFFSETS,
            "actual_offsets": offsets})
    derived_ok = False
    if maximum is not None and len(sample_60) == 1:
        count_60 = sample_60[0].get("process_handle_count")
        drop = maximum - count_60
        fraction = None if maximum == 0 else drop / float(maximum)
        derived_ok = (_number_equal(
            summary.get("handle_drop_from_peak_to_60s"), drop) and
            _number_equal(summary.get("handle_drop_fraction_from_peak_to_60s"),
                          fraction) and
            summary.get("handle_tail_trend") in {
                "DECREASING", "STABLE", "INCREASING", "INCONCLUSIVE"})
    _check(report, "daily_v2_handle_derived_fields", derived_ok)
    thresholds = (summary.get("config") or {}).get("stop_thresholds") or {}
    hard_checks = (
        ("available_memory_bytes", "min_available_memory_bytes", "min"),
        ("current_working_set_bytes", "max_current_working_set_bytes", "max"),
        ("peak_working_set_bytes", "max_peak_working_set_bytes", "max"),
        ("disk_free_bytes", "min_disk_free_bytes", "min"))
    resource_ok = all(not value.get("errors") for value in records)
    for field, threshold_name, direction in hard_checks:
        threshold = thresholds.get(threshold_name)
        for record in records:
            actual = record.get(field)
            if actual is None or threshold is None:
                resource_ok = False
            elif direction == "min" and actual < threshold:
                resource_ok = False
            elif direction == "max" and actual > threshold:
                resource_ok = False
    collection_seconds = summary.get("collection_wall_seconds")
    if (not isinstance(collection_seconds, (int, float)) or
            collection_seconds > thresholds.get("max_task_seconds", -1)):
        resource_ok = False
    _check(report, "daily_v2_non_handle_resource_thresholds", resource_ok,
           "process_handle_count is intentionally observe-only")


def _validate_routes(root: Path, summary: dict[str, Any], universe: list[str],
                     report: dict[str, Any]) -> None:
    expected_files = set()
    key_sets: dict[str, dict[str, set[tuple[str, str]]]] = defaultdict(dict)
    total_rows = 0
    empty_or_missing_symbols: set[str] = set()
    for route in summary.get("routes", []):
        route_name = f"{route.get('period')}/{route.get('adjustment')}"
        route_keys: set[tuple[str, str]] = set()
        route_rows = 0
        route_bytes = 0
        route_columns = None
        empty_or_missing_symbols.update(route.get("empty_symbols") or [])
        empty_or_missing_symbols.update(route.get("missing_symbols") or [])
        if route.get("final_failures"):
            _check(report, f"route_anomalies:{route_name}", False,
                   {"final_failures": route.get("final_failures")})
        for batch in route.get("batches", []):
            batch_number = int(batch.get("batch", 0))
            batch_size = int(summary.get("config", {}).get("read_batch_size", 0))
            expected_symbols = universe[(batch_number - 1) * batch_size:
                                        batch_number * batch_size]
            expected_hash = hashlib.sha256(
                ("\n".join(expected_symbols) + "\n").encode()
            ).hexdigest()
            counts_ok = (
                batch.get("input_symbol_count") == len(expected_symbols)
                and batch.get("input_symbol_sha256") == expected_hash
                and batch.get("nonempty_symbol_count", 0)
                + batch.get("empty_symbol_count", 0)
                + batch.get("missing_symbol_count", 0) == len(expected_symbols)
                and batch.get("returned_symbol_count", 0) <= len(expected_symbols)
                and batch.get("returned_symbol_count", 0)
                >= batch.get("nonempty_symbol_count", 0)
                   + batch.get("empty_symbol_count", 0)
            )
            _check(report, f"batch_inventory:{route_name}/{batch_number}",
                   counts_ok, {"expected_count": len(expected_symbols),
                               "expected_sha256": expected_hash})
            name = batch.get("file")
            if not name:
                all_empty = (batch.get("rows") == 0 and
                    batch.get("nonempty_symbol_count") == 0 and
                    batch.get("empty_symbol_count", 0) +
                    batch.get("missing_symbol_count", 0) == len(expected_symbols))
                _check(report, f"batch_file:{route_name}/{batch.get('batch')}",
                       all_empty, "no CSV is valid only when every input is empty/missing")
                continue
            expected_files.add(name)
            path = root / name
            if not path.is_file():
                _check(report, f"batch_file:{name}", False, "missing")
                continue
            actual_hash = file_sha256(path)
            actual_bytes = path.stat().st_size
            try:
                frame = pd.read_csv(path, dtype={"qmt_symbol": "string",
                    "qmt_index": "string"}, low_memory=False)
            except Exception as exc:
                _check(report, f"csv_parse:{name}", False,
                       f"{type(exc).__name__}: {exc}")
                continue
            passed = (actual_hash == batch.get("sha256") and
                      actual_bytes == batch.get("bytes") and
                      len(frame) == batch.get("rows") and
                      list(frame.columns) == batch.get("fields"))
            _check(report, f"csv_inventory:{name}", passed,
                   {"hash": actual_hash, "bytes": actual_bytes, "rows": len(frame)})
            missing_columns = REQUIRED_DATA_COLUMNS - set(frame.columns)
            _check(report, f"csv_required_columns:{name}", not missing_columns,
                   {"missing": sorted(missing_columns)})
            if missing_columns:
                continue
            seen_symbols = set(frame["qmt_symbol"].dropna().astype(str))
            _check(report, f"batch_symbols:{name}",
                   seen_symbols <= set(expected_symbols),
                   {"unexpected": sorted(seen_symbols - set(expected_symbols))[:20]})
            current_columns = tuple(frame.columns)
            if route_columns is None:
                route_columns = current_columns
            _check(report, f"route_schema:{name}", current_columns == route_columns)
            duplicates = int(frame.duplicated(["qmt_symbol", "qmt_index"]).sum())
            _check(report, f"duplicate_keys:{name}", duplicates == 0,
                   {"count": duplicates})
            numeric = frame[["open", "high", "low", "close", "volume"]].apply(
                pd.to_numeric, errors="coerce")
            nulls = int(numeric.isna().any(axis=1).sum())
            all_zero_ohlc = int((numeric[["open", "high", "low", "close"]] == 0)
                                .all(axis=1).sum())
            all_zero_with_volume = int((numeric == 0).all(axis=1).sum())
            _check(report, f"numeric_quality:{name}",
                   nulls == 0 and all_zero_ohlc == 0 and all_zero_with_volume == 0,
                   {"nulls": nulls, "all_zero_ohlc": all_zero_ohlc,
                    "all_zero_ohlc_volume": all_zero_with_volume})
            placeholders = int(frame["qmt_index"].astype(str)
                               .str.startswith("19700101").sum())
            labels_ok, label_details = _labels_valid(frame, summary)
            _check(report, f"time_labels:{name}", placeholders == 0 and labels_ok,
                   {"placeholders_19700101": placeholders, **label_details})
            route_keys.update(zip(frame["qmt_symbol"].astype(str),
                                  frame["qmt_index"].astype(str)))
            route_rows += len(frame)
            route_bytes += actual_bytes
        _check(report, f"route_totals:{route_name}",
               route_rows == route.get("rows") and route_bytes == route.get("bytes"),
               {"rows": route_rows, "bytes": route_bytes})
        _check(report, f"route_declared_schema:{route_name}",
               list(route_columns or ()) == route.get("columns"),
               {"declared": route.get("columns"),
                "actual": list(route_columns or ())})
        key_sets[route["period"]][route["adjustment"]] = route_keys
        total_rows += route_rows
    actual_files = {path.name for path in root.glob("*.csv")}
    _check(report, "csv_file_inventory", actual_files == expected_files,
           {"missing": sorted(expected_files - actual_files),
            "unexpected": sorted(actual_files - expected_files)})
    for period, values in key_sets.items():
        matching = set(values) == ADJUSTMENTS and len({frozenset(x)
                                                       for x in values.values()}) == 1
        _check(report, f"adjustment_key_sets:{period}", matching,
               {key: len(value) for key, value in values.items()})
    report["stats"]["csv_count"] = len(actual_files)
    report["stats"]["rows"] = total_rows
    _validate_symbol_exceptions(root, summary, empty_or_missing_symbols, report)


def _validate_symbol_exceptions(root: Path, summary: dict[str, Any],
                                anomaly_symbols: set[str],
                                report: dict[str, Any]) -> None:
    path = root / "symbol_exceptions.json"
    if not path.is_file():
        _check(report, "symbol_exceptions", not anomaly_symbols,
               {"unclassified": sorted(anomaly_symbols)})
        return
    try:
        records = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(records, list):
            raise TypeError("top level must be an array")
    except Exception as exc:
        _check(report, "symbol_exceptions", False,
               f"{type(exc).__name__}: {exc}")
        return
    by_symbol: dict[str, list[dict[str, Any]]] = defaultdict(list)
    invalid = []
    for index, value in enumerate(records, 1):
        if not isinstance(value, dict):
            invalid.append({"index": index, "reason": "not_an_object"})
            continue
        symbol = value.get("symbol")
        by_symbol[str(symbol)].append(value)
        valid = (
            isinstance(symbol, str) and bool(symbol) and
            value.get("target_start_date") == summary.get("target_start_date") and
            value.get("target_end_date") == summary.get("target_end_date") and
            value.get("classification") in LEGAL_EMPTY_CLASSIFICATIONS and
            isinstance(value.get("evidence_reference"), str) and
            bool(value.get("evidence_reference", "").strip())
        )
        if not valid:
            invalid.append({"index": index, "symbol": symbol,
                            "classification": value.get("classification")})
    conflicts = sorted(symbol for symbol, values in by_symbol.items()
                       if len(values) != 1)
    documented = set(by_symbol)
    missing = sorted(anomaly_symbols - documented)
    extra = sorted(documented - anomaly_symbols)
    passed = not invalid and not conflicts and not missing
    _check(report, "symbol_exceptions", passed, {"invalid": invalid,
        "conflicts": conflicts, "unclassified": missing,
        "classified": sorted(anomaly_symbols & documented)})
    if extra:
        _check(report, "symbol_exception_extras", False,
               {"extra": extra}, warning=True)


def _labels_valid(frame: pd.DataFrame, summary: dict[str, Any]) -> tuple[bool, dict[str, Any]]:
    task = summary["task_kind"]
    start = datetime.strptime(summary["target_start_date"], "%Y%m%d").date()
    end = datetime.strptime(summary["target_end_date"], "%Y%m%d").date()
    parsed = pd.to_datetime(frame["qmt_index"].astype(str).str[:8],
                            format="%Y%m%d", errors="coerce")
    invalid = int(parsed.isna().sum())
    dates = [value.date() for value in parsed.dropna()]
    if task == "DAILY":
        bad = sum(value != start for value in dates)
    elif task == "WEEKLY":
        bad = sum(value < start or value > end for value in dates)
    else:
        natural_end = date(end.year, end.month,
                           calendar.monthrange(end.year, end.month)[1])
        allowed = {end, natural_end}
        bad = sum(value not in allowed or value > date.today() for value in dates)
    return invalid + bad == 0, {"unparseable": invalid, "outside_or_incomplete": bad}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("run_directory", type=Path)
    args = parser.parse_args()
    report = validate_run(args.run_directory)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    raise SystemExit(0 if report["status"] == "VALIDATION_PASS" else 1)


if __name__ == "__main__":
    main()
