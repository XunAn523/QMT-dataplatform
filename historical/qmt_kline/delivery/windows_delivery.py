from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
from typing import Any, Mapping

import pandas as pd
from pandas.testing import assert_frame_equal

from ..contracts.common import (ADJUSTMENTS, CONTRACT, CONTRACT_V1, CONTRACT_V2,
                     CRITICAL_NUMERIC, EXPECTED_ROUTES,
                     KEY_COLUMNS, PERIODS, atomic_json, atomic_text, now,
                     read_json, route_key, schema_of, sha256_file)
from ..contracts.daily_import_contract import QMT_SOURCE_COLUMNS
from ..contracts.parquet_backend import PyArrowParquetBackend


def _load_validated_source(run_dir: Path) -> tuple[dict[str, Any], str]:
    run_dir = Path(run_dir).resolve()
    required = ("SUCCESS", "manifest.json", "manifest.sha256", "validation.json")
    missing = [name for name in required if not (run_dir / name).is_file()]
    if missing:
        raise ValueError("source run is not sealed and validated: " + ",".join(missing))
    validation = read_json(run_dir / "validation.json")
    if validation.get("status") != "VALIDATION_PASS":
        raise ValueError("source run validation is not PASS")
    manifest_sha = sha256_file(run_dir / "manifest.json")
    if (run_dir / "manifest.sha256").read_text(encoding="ascii").strip() != manifest_sha:
        raise ValueError("source manifest SHA mismatch")
    success = read_json(run_dir / "SUCCESS")
    if success.get("manifest_sha256") != manifest_sha:
        raise ValueError("source SUCCESS manifest SHA mismatch")
    manifest = read_json(run_dir / "manifest.json")
    if manifest.get("run_id") != validation.get("metrics", {}).get("run_id"):
        raise ValueError("source validation run_id mismatch")
    return manifest, manifest_sha


def load_frames_from_completed_csv(run_dir: Path) -> tuple[dict[tuple[str, str], pd.DataFrame],
                                                             dict[str, Any], str]:
    run_dir = Path(run_dir).resolve()
    source, source_sha = _load_validated_source(run_dir)
    frames: dict[tuple[str, str], pd.DataFrame] = {}
    for route in source.get("routes", []):
        key = (str(route["period"]), str(route["adjustment"]))
        parts = []
        for entry in route.get("files", []):
            path = run_dir / entry["file"]
            if sha256_file(path) != entry["sha256"]:
                raise ValueError("source CSV SHA mismatch: " + entry["file"])
            parts.append(pd.read_csv(path, dtype={"qmt_symbol": "string",
                                                  "qmt_index": "string"}))
        frames[key] = (pd.concat(parts, ignore_index=True) if parts else
                       pd.DataFrame(columns=(route.get("schema") or
                                             QMT_SOURCE_COLUMNS)))
    return frames, source, source_sha


def _normalized(frame: pd.DataFrame) -> pd.DataFrame:
    result = frame.copy()
    for column in KEY_COLUMNS:
        if column in result:
            result[column] = result[column].astype("string")
    return result.reset_index(drop=True)


def _numeric_summary(frame: pd.DataFrame) -> dict[str, dict[str, float | int | None]]:
    result = {}
    for column in CRITICAL_NUMERIC:
        if column not in frame:
            continue
        values = pd.to_numeric(frame[column], errors="coerce")
        result[column] = {"non_null": int(values.notna().sum()),
                          "sum": None if values.notna().sum() == 0 else float(values.sum()),
                          "min": None if values.notna().sum() == 0 else float(values.min()),
                          "max": None if values.notna().sum() == 0 else float(values.max())}
    return result


def _verify_roundtrip(before: pd.DataFrame, after: pd.DataFrame,
                      period: str, adjustment: str,
                      allow_duplicate_business_keys: bool = False) -> dict[str, Any]:
    left, right = _normalized(before), _normalized(after)
    if list(left.columns) != list(right.columns):
        raise ValueError("Parquet schema order mismatch for " + route_key(period, adjustment))
    assert_frame_equal(left, right, check_dtype=False, check_exact=True)
    duplicate_business_keys = int(left.duplicated(list(KEY_COLUMNS)).sum())
    if duplicate_business_keys and not allow_duplicate_business_keys:
        raise ValueError("duplicate business key before delivery")
    symbols = sorted(left["qmt_symbol"].dropna().astype(str).unique().tolist())
    indexes = left["qmt_index"].dropna().astype(str)
    return {"row_count": len(left), "schema": schema_of(left), "symbols": symbols,
            "first_qmt_index": None if indexes.empty else indexes.min(),
            "last_qmt_index": None if indexes.empty else indexes.max(),
            "duplicate_business_keys": duplicate_business_keys,
            "numeric_summary": _numeric_summary(left),
            "conversion_check": "PASS"}


def build_delivery_from_frames(*, frames: Mapping[tuple[str, str], pd.DataFrame],
                               source_manifest: Mapping[str, Any],
                               source_manifest_sha256: str,
                               delivery_root: Path,
                               backend=None,
                               source_format: str = "qmt_completed_raw_batch") -> Path:
    backend = backend or PyArrowParquetBackend()
    run_id = str(source_manifest["run_id"])
    if set(frames) != EXPECTED_ROUTES:
        raise ValueError("DAILY delivery requires exactly 18 routes")
    delivery_root = Path(delivery_root).resolve()
    staging = delivery_root / "staging" / run_id
    ready = delivery_root / "ready" / run_id
    if staging.exists() or ready.exists():
        raise FileExistsError("delivery run already exists: " + run_id)
    staging.mkdir(parents=True)
    entries = []
    try:
        for period in PERIODS:
            for adjustment in ADJUSTMENTS:
                frame = _normalized(frames[(period, adjustment)])
                filename = f"{period}_{adjustment}_part_00001.parquet"
                path = staging / filename
                backend.write(frame, path)
                roundtrip = _verify_roundtrip(frame, backend.read(path), period, adjustment)
                metadata = backend.metadata(path)
                if set(str(value).upper() for value in metadata["compression"]) != {"ZSTD"}:
                    raise ValueError("Parquet compression is not ZSTD")
                entries.append({"file": filename, "period": period,
                    "adjustment": adjustment, "shard": 1,
                    "bytes": path.stat().st_size, "sha256": sha256_file(path),
                    **roundtrip, "parquet": metadata})
        manifest = {"schema_version": 1, "contract": CONTRACT,
            "task_kind": "DAILY", "run_id": run_id,
            "target_trade_date": source_manifest["target_trade_date"],
            "acceptance_smoke": bool(source_manifest.get("acceptance_smoke")),
            "source_manifest_sha256": source_manifest_sha256,
            "source_format_for_this_delivery": source_format,
            "production_source_boundary": "qmt_completed_raw_batch",
            "conversion_runtime": "windows_external_python",
            "qmt_direct_parquet_status": "UNSUPPORTED_CURRENT_ENVIRONMENT",
            "qmt_direct_parquet_evidence": "ModuleNotFoundError: No module named 'pyarrow'",
            "format": "parquet", "compression": "zstd",
            "route_count": 18, "files": entries,
            "totals": {"files": len(entries),
                       "rows": sum(item["row_count"] for item in entries),
                       "bytes": sum(item["bytes"] for item in entries)},
            "created_at": now()}
        atomic_json(staging / "manifest.json", manifest)
        manifest_sha = sha256_file(staging / "manifest.json")
        atomic_text(staging / "manifest.sha256", manifest_sha)
        validate_delivery(staging, backend=backend)
        ready.parent.mkdir(parents=True, exist_ok=True)
        os.replace(staging, ready)
        return ready
    except Exception:
        raise


def build_delivery_from_completed_csv(run_dir: Path, delivery_root: Path,
                                      backend=None) -> Path:
    from .delivery_v2 import build_delivery_v3_from_completed_csv

    return build_delivery_v3_from_completed_csv(
        run_dir, delivery_root, backend=backend
    )


def validate_delivery(delivery_dir: Path, backend=None) -> dict[str, Any]:
    delivery_dir = Path(delivery_dir).resolve()
    manifest = read_json(delivery_dir / "manifest.json")
    contract = manifest.get("contract")
    if contract == CONTRACT_V1:
        return _validate_delivery_v1(delivery_dir, backend=backend)
    if contract == CONTRACT_V2:
        return {"delivery_version": CONTRACT_V2,
                "clickhouse_import_eligibility":
                    "NOT_ELIGIBLE_FOR_CLICKHOUSE_DAILY_IMPORT"}
    from ..contracts.common import CONTRACT_V3
    if contract == CONTRACT_V3:
        from .delivery_v2 import validate_delivery_v3

        return validate_delivery_v3(delivery_dir, backend=backend)
    raise ValueError("unsupported delivery contract version")


def _validate_delivery_v1(delivery_dir: Path, backend=None) -> dict[str, Any]:
    backend = backend or PyArrowParquetBackend()
    delivery_dir = Path(delivery_dir).resolve()
    manifest = read_json(delivery_dir / "manifest.json")
    actual_manifest_sha = sha256_file(delivery_dir / "manifest.json")
    if (delivery_dir / "manifest.sha256").read_text(encoding="ascii").strip() != actual_manifest_sha:
        raise ValueError("delivery manifest SHA mismatch")
    if manifest.get("contract") != CONTRACT or manifest.get("route_count") != 18:
        raise ValueError("delivery contract mismatch")
    keys = {(item["period"], item["adjustment"]) for item in manifest["files"]}
    if keys != EXPECTED_ROUTES or len(manifest["files"]) != 18:
        raise ValueError("delivery routes are not exactly DAILY 18")
    rows = size = 0
    expected_names = {item["file"] for item in manifest["files"]}
    actual_names = {path.name for path in delivery_dir.iterdir() if path.is_file()}
    if actual_names != expected_names | {"manifest.json", "manifest.sha256"}:
        raise ValueError("delivery file inventory mismatch")
    for entry in manifest["files"]:
        path = delivery_dir / entry["file"]
        if not path.is_file() or sha256_file(path) != entry["sha256"]:
            raise ValueError("delivery file SHA mismatch: " + entry["file"])
        frame = _normalized(backend.read(path))
        if len(frame) != entry["row_count"] or schema_of(frame) != entry["schema"]:
            raise ValueError("delivery row/schema mismatch: " + entry["file"])
        if frame.duplicated(list(KEY_COLUMNS)).any():
            raise ValueError("delivery duplicate business key: " + entry["file"])
        symbols = sorted(frame["qmt_symbol"].dropna().astype(str).unique().tolist())
        indexes = frame["qmt_index"].dropna().astype(str)
        first_index = None if indexes.empty else indexes.min()
        last_index = None if indexes.empty else indexes.max()
        if (symbols != entry["symbols"] or
                first_index != entry["first_qmt_index"] or
                last_index != entry["last_qmt_index"]):
            raise ValueError("delivery symbol/time range mismatch: " + entry["file"])
        if _numeric_summary(frame) != entry["numeric_summary"]:
            raise ValueError("delivery numeric summary mismatch: " + entry["file"])
        rows += len(frame)
        size += path.stat().st_size
    if manifest["totals"] != {"files": 18, "rows": rows, "bytes": size}:
        raise ValueError("delivery totals mismatch")
    return {"delivery_version": CONTRACT_V1,
            "status": "VALIDATION_PASS", "run_id": manifest["run_id"],
            "manifest_sha256": actual_manifest_sha, "rows": rows, "files": 18,
            "clickhouse_import_eligibility":
                "NOT_ELIGIBLE_FOR_CLICKHOUSE_DAILY_IMPORT"}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("source_run", type=Path)
    parser.add_argument("delivery_root", type=Path)
    args = parser.parse_args()
    path = build_delivery_from_completed_csv(args.source_run, args.delivery_root)
    print(json.dumps(validate_delivery(path), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
