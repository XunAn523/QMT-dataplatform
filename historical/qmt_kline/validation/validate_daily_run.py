"""Offline validator for a published production QMT DAILY run."""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

PERIODS = ("1m", "5m", "15m", "30m", "1h", "1d")
ADJUSTMENTS = ("none", "qfq", "hfq")
EXPECTED_ROUTES = {(period, adjustment) for period in PERIODS
                   for adjustment in ADJUSTMENTS}
NUMERIC_FIELDS = {"open", "high", "low", "close", "volume", "amount"}
def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def symbol_hash(symbols: list[str]) -> str:
    return hashlib.sha256(("\n".join(symbols) + "\n").encode("ascii")).hexdigest()


def load_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    values = []
    with path.open("r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, 1):
            if line.strip():
                try:
                    values.append(json.loads(line))
                except Exception as exc:
                    raise ValueError(f"invalid JSONL {path.name}:{line_number}: {exc}")
    return values


def rebuild_calls(records: list[dict[str, Any]], call_type: str) -> dict[str, int]:
    groups: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    fallback_groups: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for record in records:
        record_type = record.get("call_type")
        if record_type != call_type and not (
                call_type == "read" and record_type == "read_symbol_fallback"):
            continue
        if record_type == "read_symbol_fallback":
            key = (record.get("period"), record.get("adjustment"),
                   record.get("batch_index"), record.get("symbol"))
            fallback_groups.setdefault(key, []).append(record)
            continue
        if call_type == "download":
            key = (record.get("period"), record.get("symbol"))
        else:
            key = (record.get("period"), record.get("adjustment"),
                   record.get("batch_index"), record.get("batch_symbol_sha256"))
        groups.setdefault(key, []).append(record)
    recovered = final_failures = attempts = 0
    for values in groups.values():
        values.sort(key=lambda value: int(value.get("attempt", 0)))
        attempts += len(values)
        if values[-1].get("success") is True and len(values) > 1:
            recovered += 1
        if values[-1].get("success") is not True:
            final_failures += 1
    fallback_attempts = sum(len(values) for values in fallback_groups.values())
    fallback_batches = len({key[:3] for key in fallback_groups})
    unresolved = sum(
        1 for values in fallback_groups.values()
        if sorted(values, key=lambda value: int(value.get("attempt", 0)))[-1].get(
            "success") is not True)
    return {"logical_calls": len(groups), "attempts": attempts,
            "recovered_retry_successes": recovered,
            "final_failures": final_failures,
            "fallback_batches": fallback_batches,
            "fallback_symbol_calls": len(fallback_groups),
            "fallback_attempts": fallback_attempts,
            "unresolved_final_failures": unresolved}


def index_trade_date(value: Any) -> str | None:
    text = str(value).strip()
    digits = "".join(ch for ch in text if ch.isdigit())
    if digits.startswith("19700101") or digits in {"0", "00"}:
        return "19700101"
    if len(digits) >= 8 and digits[:4] in {str(year) for year in range(1990, 2101)}:
        return digits[:8]
    if len(digits) >= 13 and digits[:13].isdigit():
        try:
            return datetime.fromtimestamp(int(digits[:13]) / 1000,
                                          timezone.utc).strftime("%Y%m%d")
        except (ValueError, OSError, OverflowError):
            pass
    if len(digits) >= 10 and digits[:10].isdigit() and not digits.startswith("20"):
        try:
            return datetime.fromtimestamp(int(digits[:10]),
                                          timezone.utc).strftime("%Y%m%d")
        except (ValueError, OSError, OverflowError):
            pass
    return digits[:8] if len(digits) >= 8 else None


def validate_run(run_dir: Path) -> dict[str, Any]:
    run_dir = Path(run_dir).resolve()
    errors: list[str] = []
    warnings: list[str] = []

    def require(condition: bool, message: str) -> None:
        if not condition:
            errors.append(message)

    success_path = run_dir / "SUCCESS"
    manifest_path = run_dir / "manifest.json"
    manifest_hash_path = run_dir / "manifest.sha256"
    require(success_path.is_file(), "SUCCESS missing")
    require(manifest_path.is_file(), "manifest.json missing")
    require(manifest_hash_path.is_file(), "manifest.sha256 missing")
    if errors:
        return _finish(run_dir, errors, warnings, {})

    manifest = load_json(manifest_path)
    success = load_json(success_path)
    expected_manifest_hash = manifest_hash_path.read_text(encoding="ascii").strip()
    actual_manifest_hash = sha256_file(manifest_path)
    require(expected_manifest_hash == actual_manifest_hash, "manifest SHA mismatch")
    require(success.get("manifest_sha256") == actual_manifest_hash,
            "SUCCESS manifest SHA mismatch")
    require(manifest.get("schema_version") == 1, "manifest schema_version invalid")
    require(manifest.get("task_kind") == "DAILY", "manifest task_kind is not DAILY")
    require(success.get("task_kind") == "DAILY", "SUCCESS task_kind is not DAILY")
    require(success.get("run_id") == manifest.get("run_id"), "run_id mismatch")
    require(success.get("target_trade_date") == manifest.get("target_trade_date"),
            "target date mismatch")
    acceptance_smoke = manifest.get("acceptance_smoke")
    require(isinstance(acceptance_smoke, bool), "acceptance_smoke marker missing")
    require(success.get("acceptance_smoke") == acceptance_smoke,
            "SUCCESS acceptance_smoke mismatch")
    require(manifest.get("read_batch_size") == 10, "read_batch_size is not 10")
    require(manifest.get("base_download_periods") == ["1m", "5m", "1d"],
            "base download periods mismatch")
    require(manifest.get("qmt_call_contract") == {
        "count": -1, "fill_data": False, "subscribe": False},
        "QMT call contract mismatch")

    universe_path = run_dir / str(manifest.get("universe_file", ""))
    require(universe_path.is_file(), "universe file missing")
    universe = load_json(universe_path) if universe_path.is_file() else {}
    symbols = universe.get("symbols", [])
    require(isinstance(symbols, list) and symbols == sorted(set(symbols)),
            "universe is not sorted and unique")
    if isinstance(symbols, list):
        require(symbol_hash(symbols) == manifest.get("universe_sha256"),
                "universe SHA mismatch")
        require(len(symbols) == manifest.get("universe_count"),
                "universe count mismatch")
        if acceptance_smoke:
            require(len(symbols) == 1, "acceptance smoke universe is not one symbol")
            require(universe.get("source") == "acceptance_smoke",
                    "acceptance smoke universe source mismatch")
            require(manifest.get("acceptance_symbols") == symbols,
                    "acceptance smoke symbols mismatch")
        else:
            require(manifest.get("acceptance_symbols") is None,
                    "production manifest contains acceptance symbols")

    listed = {entry.get("file"): entry for entry in manifest.get("files", [])}
    actual_inventory = {path.name for path in run_dir.iterdir() if path.is_file()}
    expected_unlisted = {"manifest.json", "manifest.sha256", "SUCCESS",
                         "validation.json"}
    require(set(listed) == actual_inventory - expected_unlisted,
            "manifest file inventory mismatch")
    for name, entry in listed.items():
        path = run_dir / str(name)
        require(path.is_file(), f"inventory file missing: {name}")
        if path.is_file():
            require(path.stat().st_size == entry.get("bytes"),
                    f"inventory byte count mismatch: {name}")
            require(sha256_file(path) == entry.get("sha256"),
                    f"inventory SHA mismatch: {name}")

    routes = manifest.get("routes", [])
    route_keys = {(r.get("period"), r.get("adjustment")) for r in routes}
    require(len(routes) == 18 and route_keys == EXPECTED_ROUTES,
            "18-route contract mismatch")
    target = str(manifest.get("target_trade_date"))
    route_file_names: set[str] = set()
    route_rows = 0
    anomalies: set[str] = set()
    for route in routes:
        period = route.get("period")
        adjustment = route.get("adjustment")
        expected_qmt_adjustment = {"none": "none", "qfq": "front",
                                   "hfq": "back"}.get(adjustment)
        require(route.get("qmt_adjustment") == expected_qmt_adjustment,
                f"QMT adjustment mismatch: {period}/{adjustment}")
        require(route.get("batch_count") == math.ceil(len(symbols) / 10),
                f"batch count mismatch: {period}/{adjustment}")
        batch_symbols: set[str] = set()
        actual_symbols: set[str] = set()
        computed_rows = computed_bytes = 0
        schema = route.get("schema")
        for entry in route.get("files", []):
            name = entry.get("file")
            route_file_names.add(str(name))
            batch_symbols.update(entry.get("input_symbols", []))
            path = run_dir / str(name)
            if not path.is_file():
                continue
            require(sha256_file(path) == entry.get("sha256"),
                    f"route file SHA mismatch: {name}")
            frame = pd.read_csv(path, dtype={"qmt_symbol": str, "qmt_index": str})
            require(list(frame.columns) == schema, f"schema mismatch: {name}")
            require(not frame.duplicated(["qmt_symbol", "qmt_index"]).any(),
                    f"duplicate keys: {name}")
            require(set(frame["qmt_symbol"].dropna().astype(str)).issubset(set(symbols)),
                    f"unknown symbol: {name}")
            actual_symbols.update(frame["qmt_symbol"].dropna().astype(str))
            dates = {index_trade_date(value) for value in frame["qmt_index"]}
            require("19700101" not in dates, f"19700101 placeholder: {name}")
            require(all(value in {target, None} for value in dates),
                    f"time outside target date: {name}")
            numeric = [column for column in frame.columns if column.lower() in NUMERIC_FIELDS]
            if numeric:
                converted = frame[numeric].apply(pd.to_numeric, errors="coerce")
                require(not converted.isna().all(axis=1).any(),
                        f"all numeric fields invalid: {name}")
                require(not ((converted.fillna(0) == 0).all(axis=1)).any(),
                        f"all-zero placeholder row: {name}")
            require(len(frame) == entry.get("rows"), f"file row count mismatch: {name}")
            computed_rows += len(frame)
            computed_bytes += path.stat().st_size
        empty = route.get("empty_symbols", [])
        missing = route.get("missing_symbols", [])
        require(empty == sorted(set(empty)) and missing == sorted(set(missing)),
                f"empty/missing evidence is not sorted unique: {period}/{adjustment}")
        require(not set(empty) & set(missing),
                f"empty/missing evidence overlaps: {period}/{adjustment}")
        require(set(empty) | set(missing) <= set(symbols),
                f"empty/missing symbol outside universe: {period}/{adjustment}")
        anomalies.update(empty)
        anomalies.update(missing)
        batch_symbols.update(empty)
        batch_symbols.update(missing)
        require(batch_symbols == set(symbols),
                f"batch symbol inventory mismatch: {period}/{adjustment}")
        require(actual_symbols == set(symbols) - set(empty) - set(missing),
                f"returned symbol coverage mismatch: {period}/{adjustment}")
        require(computed_rows == route.get("row_count"),
                f"route row total mismatch: {period}/{adjustment}")
        require(computed_bytes == route.get("byte_count"),
                f"route byte total mismatch: {period}/{adjustment}")
        route_rows += computed_rows
    listed_csv = {name for name in listed if str(name).lower().endswith(".csv")}
    require(route_file_names == listed_csv, "route CSV inventory mismatch")

    require(sorted(anomalies) == sorted(set(manifest.get("empty_symbols", [])) |
                                        set(manifest.get("missing_symbols", []))),
            "run-level empty/missing evidence mismatch")

    calls_path = run_dir / "calls.jsonl"
    require(calls_path.is_file(), "calls.jsonl missing")
    calls = read_jsonl(calls_path) if calls_path.is_file() else []
    rebuilt = {kind: rebuild_calls(calls, kind) for kind in ("download", "read")}
    manifest_calls = manifest.get("retry_statistics", {})
    for kind in ("download", "read"):
        require(rebuilt[kind] == manifest_calls.get(kind),
                f"{kind} call aggregate mismatch")
        if kind == "download":
            require(rebuilt[kind]["final_failures"] == 0,
                    "download final failure is not zero")
        else:
            require(rebuilt[kind]["unresolved_final_failures"] == 0,
                    "read fallback has unresolved final failure")
            require(rebuilt[kind]["final_failures"] ==
                    rebuilt[kind]["fallback_batches"],
                    "read failed batch/fallback evidence mismatch")
        rate = (rebuilt[kind]["recovered_retry_successes"] /
                rebuilt[kind]["logical_calls"] if rebuilt[kind]["logical_calls"] else 0.0)
        threshold = manifest.get("post_run_acceptance", {}).get(
            f"{kind}_recovered_retry_rate_max")
        require(threshold == 0.005, f"{kind} retry threshold snapshot mismatch")
        if threshold is not None:
            require(rate <= threshold, f"{kind} recovered retry rate exceeded")
    require(rebuilt["download"]["logical_calls"] == len(symbols) * 3,
            "download logical call count mismatch")
    require(rebuilt["read"]["logical_calls"] == math.ceil(len(symbols) / 10) * 18,
            "read logical call count mismatch")

    resources_path = run_dir / "resources.jsonl"
    require(resources_path.is_file(), "resources.jsonl missing")
    resources = read_jsonl(resources_path) if resources_path.is_file() else []
    require(bool(resources), "resources.jsonl empty")
    require(manifest.get("process_handle_policy") == "OBSERVE_ONLY",
            "process handle policy mismatch")

    success_mtime = success_path.stat().st_mtime_ns
    later = [path.name for path in run_dir.iterdir() if path.is_file()
             and path.name != "validation.json" and path.stat().st_mtime_ns > success_mtime]
    require(not later, "SUCCESS was not the final seal: " + ",".join(later))
    metrics = {"run_id": manifest.get("run_id"),
               "target_trade_date": target, "universe_count": len(symbols),
               "route_count": len(routes), "csv_file_count": len(listed_csv),
               "row_count": route_rows, "calls": rebuilt,
               "manifest_sha256": actual_manifest_hash}
    return _finish(run_dir, errors, warnings, metrics)


def _finish(run_dir: Path, errors: list[str], warnings: list[str],
            metrics: dict[str, Any]) -> dict[str, Any]:
    result = {"schema_version": 1,
              "status": "VALIDATION_PASS" if not errors else "VALIDATION_FAIL",
              "validated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
              "run_directory": str(run_dir), "errors": errors,
              "warnings": warnings, "metrics": metrics}
    temporary = run_dir / "validation.json.tmp"
    with temporary.open("w", encoding="utf-8") as handle:
        json.dump(result, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, run_dir / "validation.json")
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("run_directory", type=Path)
    args = parser.parse_args()
    result = validate_run(args.run_directory)
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0 if result["status"] == "VALIDATION_PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
