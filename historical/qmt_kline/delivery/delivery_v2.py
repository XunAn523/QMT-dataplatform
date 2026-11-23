"""Self-contained QMT DAILY delivery contracts (v2 legacy, v3 importable)."""

from __future__ import annotations

import hashlib
import math
import os
import re
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

import pandas as pd

from ..contracts.common import (
    ADJUSTMENTS,
    CONTRACT_V3,
    CRITICAL_NUMERIC,
    EXPECTED_ROUTES,
    KEY_COLUMNS,
    PERIODS,
    atomic_json,
    atomic_text,
    read_json,
    route_key,
    schema_of,
    sha256_file,
)
from ..contracts.daily_import_contract import (
    COVERAGE_CONTRACT,
    aggregate_run_coverage,
    derive_universe_members,
    make_route_coverage,
    universe_snapshot_id,
)
from ..contracts.parquet_backend import PyArrowParquetBackend
from .windows_delivery import (
    _load_validated_source,
    _normalized,
    _numeric_summary,
    _verify_roundtrip,
    load_frames_from_completed_csv,
)


UNIVERSE_CONTRACT = "qmt_daily_universe_v1"
EXPECTED_ROUTE_NAMES = tuple(
    route_key(period, adjustment)
    for period in PERIODS
    for adjustment in ADJUSTMENTS
)

_SHANGHAI = ZoneInfo("Asia/Shanghai")
_SYMBOL_RE = re.compile(r"^[0-9]{6}\.(SH|SZ|BJ)$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
DELIVERY_VALIDATION_BATCH_ROWS = 100_000


def _ordered_routes(routes):
    values = tuple((period, adjustment) for period in PERIODS
                   for adjustment in ADJUSTMENTS if (period, adjustment) in routes)
    if (not values or set(values) != set(routes) or any(
            {adjustment for candidate, adjustment in values if candidate == period}
            != set(ADJUSTMENTS) for period in {candidate for candidate, _ in values})):
        raise ValueError("BACKFILL routes must contain all three adjustments per selected period")
    return values


def _task_routes(task_kind, routes):
    ordered = _ordered_routes(routes)
    if task_kind == "DAILY" and set(ordered) != EXPECTED_ROUTES:
        raise ValueError("DAILY delivery v2 requires exactly 18 routes")
    return ordered


def canonical_universe_bytes(symbols: Sequence[str]) -> bytes:
    """Canonical set representation: sorted ASCII symbols, LF after every item."""
    values = list(symbols)
    if not values:
        raise ValueError("universe symbols must not be empty")
    if any(not isinstance(value, str) or not _SYMBOL_RE.fullmatch(value)
           for value in values):
        raise ValueError("universe contains an invalid symbol")
    if len(values) != len(set(values)):
        raise ValueError("universe contains duplicate symbols")
    return ("\n".join(sorted(values)) + "\n").encode("ascii")


def canonical_universe_sha256(symbols: Sequence[str]) -> str:
    return hashlib.sha256(canonical_universe_bytes(symbols)).hexdigest()


def utc_milliseconds(value: str | datetime, name: str) -> str:
    """Normalize an aware timestamp, or a QMT-local naive timestamp, to UTC ms."""
    if isinstance(value, str):
        if not value:
            raise ValueError(f"{name} must not be empty")
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"{name} must be ISO-8601") from exc
    elif isinstance(value, datetime):
        parsed = value
    else:
        raise ValueError(f"{name} must be ISO-8601 text or datetime")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=_SHANGHAI)
    if parsed.microsecond % 1000:
        raise ValueError(f"{name} exceeds millisecond precision")
    result = parsed.astimezone(timezone.utc).isoformat(timespec="milliseconds")
    return result.replace("+00:00", "Z")


def build_universe_snapshot(
    source_universe: Mapping[str, Any], target_trade_date: str
) -> dict[str, Any]:
    effective_date = _target_date(target_trade_date)
    symbols = source_universe.get("symbols")
    if not isinstance(symbols, list):
        raise ValueError("source universe symbols must be a list")
    digest = canonical_universe_sha256(symbols)
    if (source_universe.get("selected_count") is not None and
            source_universe.get("selected_count") != len(symbols)):
        raise ValueError("source universe selected_count mismatch")
    source_digest = source_universe.get("sha256")
    if source_digest is not None and source_digest != digest:
        raise ValueError("source universe SHA mismatch")
    source_mode = source_universe.get("source")
    source_entries = source_universe.get("sources")
    if not isinstance(source_entries, list) or any(
        not isinstance(item, Mapping) or not isinstance(item.get("name"), str)
        for item in source_entries
    ):
        raise ValueError("source universe sector evidence is invalid")
    derive_universe_members(sorted(symbols), source_mode, source_entries)
    return {
        "schema_version": 1,
        "contract": UNIVERSE_CONTRACT,
        "universe_snapshot_id": ("backfill_" if source_mode == "backfill" else "") + universe_snapshot_id(effective_date, digest),
        "effective_date": effective_date.isoformat(),
        "generated_at": utc_milliseconds(
            source_universe.get("generated_at"), "universe generated_at"
        ),
        "source": source_mode,
        "sources": source_entries,
        "acceptance_smoke": bool(source_universe.get("acceptance_smoke")),
        "symbol_count": len(symbols),
        "symbols": sorted(symbols),
        "universe_sha256": digest,
    }


def build_delivery_v3_from_frames(
    *,
    frames: Mapping[tuple[str, str], Any],
    source_manifest: Mapping[str, Any],
    source_manifest_sha256: str,
    source_universe: Mapping[str, Any],
    delivery_root: Path,
    backend=None,
    source_format: str = "qmt_completed_raw_batch",
    task_kind: str = "DAILY",
    priority_check=None,
) -> Path:
    if task_kind not in {"DAILY", "BACKFILL"}:
        raise ValueError("unsupported delivery task kind")
    backend = backend or PyArrowParquetBackend()
    ordered_routes = _task_routes(task_kind, set(frames))
    _sha256_text(source_manifest_sha256, "source_manifest_sha256")
    run_id = _required_text(source_manifest, "run_id")
    target = _required_text(source_manifest, "target_trade_date")
    collected_at = utc_milliseconds(
        source_manifest.get("collection_completed_at"), "collection_completed_at"
    )
    universe = build_universe_snapshot(source_universe, target)
    if source_manifest.get("universe_sha256") != universe["universe_sha256"]:
        raise ValueError("source manifest and universe SHA mismatch")
    if source_manifest.get("universe_count") != universe["symbol_count"]:
        raise ValueError("source manifest and universe count mismatch")

    root = Path(delivery_root).resolve()
    staging = root / "staging" / run_id
    ready = root / "ready" / run_id
    if staging.exists() or ready.exists():
        raise FileExistsError("delivery run already exists: " + run_id)
    staging.mkdir(parents=True)

    atomic_json(staging / "universe.json", universe)
    entries: list[dict[str, Any]] = []
    for period, adjustment in ordered_routes:
        if priority_check:
            priority_check()
        frame = _normalized(frames[(period, adjustment)])
        filename = f"{period}_{adjustment}_part_00001.parquet"
        path = staging / filename
        backend.write(frame, path)
        roundtrip = _verify_roundtrip(
            frame, backend.read(path), period, adjustment,
            allow_duplicate_business_keys=(task_kind == "BACKFILL"),
        )
        metadata = backend.metadata(path)
        if set(str(value).upper() for value in metadata["compression"]) != {"ZSTD"}:
            raise ValueError("Parquet compression is not ZSTD")
        entries.append({
            "file": filename,
            "period": period,
            "adjustment": adjustment,
            "shard": 1,
            "bytes": path.stat().st_size,
            "sha256": sha256_file(path),
            **roundtrip,
            "current_row_count": roundtrip["row_count"] - roundtrip[
                "duplicate_business_keys"
            ],
            "parquet": metadata,
        })

    source_routes = source_manifest.get("routes")
    if not isinstance(source_routes, list):
        raise ValueError("sealed source manifest route coverage is missing")
    source_by_route = {
        (item.get("period"), item.get("adjustment")): item
        for item in source_routes if isinstance(item, Mapping)
    }
    if set(source_by_route) != set(ordered_routes):
        raise ValueError("sealed source route coverage differs from delivery routes")
    coverages = []
    for entry in entries:
        source_route = source_by_route[(entry["period"], entry["adjustment"])]
        coverages.append(make_route_coverage(
            entry["period"], entry["adjustment"], universe["symbols"],
            entry["symbols"], source_route.get("empty_symbols"),
            source_route.get("missing_symbols"), row_count=entry["row_count"],
        ))

    file_count = len(entries)
    row_count = sum(item["row_count"] for item in entries)
    duplicate_business_keys = sum(item["duplicate_business_keys"] for item in entries)
    byte_count = sum(item["bytes"] for item in entries)
    created_at = datetime.now(timezone.utc)
    created_at = created_at.replace(microsecond=created_at.microsecond // 1000 * 1000)
    manifest = {
        "schema_version": 3,
        "contract": CONTRACT_V3,
        "delivery_schema_version": CONTRACT_V3,
        "task_kind": task_kind,
        "run_id": run_id,
        "target_trade_date": target,
        "collection_completed_at": collected_at,
        "acceptance_smoke": bool(source_manifest.get("acceptance_smoke")),
        "source_manifest_sha256": source_manifest_sha256,
        "source_format_for_this_delivery": source_format,
        "production_source_boundary": "qmt_completed_raw_batch",
        "conversion_runtime": "windows_external_python",
        "qmt_direct_parquet_status": "UNSUPPORTED_CURRENT_ENVIRONMENT",
        "qmt_direct_parquet_evidence": "ModuleNotFoundError: No module named 'pyarrow'",
        "format": "parquet",
        "compression": "zstd",
        "universe_file": "universe.json",
        "universe_snapshot_id": universe["universe_snapshot_id"],
        "universe_sha256": universe["universe_sha256"],
        "expected_routes": [route_key(*route) for route in ordered_routes],
        "route_count": len(entries),
        "file_count": file_count,
        "row_count": row_count,
        "current_row_count": row_count - duplicate_business_keys,
        "duplicate_business_keys": duplicate_business_keys,
        "byte_count": byte_count,
        "files": entries,
        "coverage": {"contract": COVERAGE_CONTRACT, "routes": coverages},
        "totals": {"files": file_count, "rows": row_count, "bytes": byte_count},
        "created_at": utc_milliseconds(created_at, "created_at"),
    }
    atomic_json(staging / "manifest.json", manifest)
    atomic_text(staging / "manifest.sha256", sha256_file(staging / "manifest.json"))
    if priority_check:
        priority_check()
    validate_delivery_v3(staging, backend=backend, expected_task_kind=task_kind)
    ready.parent.mkdir(parents=True, exist_ok=True)
    os.replace(staging, ready)
    return ready


def build_delivery_v3_from_completed_csv(
    run_dir: Path, delivery_root: Path, backend=None
) -> Path:
    run_dir = Path(run_dir).resolve()
    frames, source, source_sha = load_frames_from_completed_csv(run_dir)
    # Re-check the sealed source here so the evidence path cannot be selected by frames.
    _load_validated_source(run_dir)
    universe_name = _plain_name(source.get("universe_file"), "source universe_file")
    universe_path = run_dir / universe_name
    if not universe_path.is_file():
        raise ValueError("sealed source universe.json is missing")
    return build_delivery_v3_from_frames(
        frames=frames,
        source_manifest=source,
        source_manifest_sha256=source_sha,
        source_universe=read_json(universe_path),
        delivery_root=delivery_root,
        backend=backend,
        source_format="sealed_csv_evidence",
    )


def validate_delivery_v3(delivery_dir: Path, backend=None, *, expected_task_kind="DAILY") -> dict[str, Any]:
    backend = backend or PyArrowParquetBackend()
    root = Path(delivery_dir).resolve()
    manifest_path = root / "manifest.json"
    manifest = read_json(manifest_path)
    actual_manifest_sha = sha256_file(manifest_path)
    sha_path = root / "manifest.sha256"
    if not sha_path.is_file() or sha_path.read_text(encoding="ascii").strip() != actual_manifest_sha:
        raise ValueError("delivery manifest SHA mismatch")
    if (manifest.get("contract") != CONTRACT_V3 or
            manifest.get("delivery_schema_version") != CONTRACT_V3 or
            manifest.get("schema_version") != 3):
        raise ValueError("delivery v3 version mismatch")
    if expected_task_kind not in {"DAILY", "BACKFILL"} or manifest.get("task_kind") != expected_task_kind:
        raise ValueError("delivery task_kind must be " + expected_task_kind)
    _required_text(manifest, "run_id")
    target = _required_text(manifest, "target_trade_date")
    _target_date(target)
    collected_at = utc_milliseconds(
        manifest.get("collection_completed_at"), "collection_completed_at"
    )
    if collected_at != manifest.get("collection_completed_at"):
        raise ValueError("collection_completed_at is not canonical UTC milliseconds")

    universe_name = _plain_name(manifest.get("universe_file"), "universe_file")
    if universe_name != "universe.json":
        raise ValueError("delivery v2 universe_file must be universe.json")
    universe_path = root / universe_name
    if not universe_path.is_file():
        raise ValueError("delivery universe.json is missing")
    universe = read_json(universe_path)
    _validate_universe(universe, manifest, target)
    universe_symbols = set(universe["symbols"])

    coverage = manifest.get("coverage")
    if not isinstance(coverage, Mapping) or coverage.get("contract") != COVERAGE_CONTRACT:
        raise ValueError(
            "NOT_ELIGIBLE_FOR_CLICKHOUSE_DAILY_IMPORT: required coverage evidence is missing"
        )
    coverage_items = coverage.get("routes")
    if not isinstance(coverage_items, list):
        raise ValueError("delivery coverage routes must be a list")
    coverage_by_route = {
        (item.get("period"), item.get("adjustment")): item
        for item in coverage_items if isinstance(item, Mapping)
    }
    expected_routes = manifest.get("expected_routes")
    if not isinstance(expected_routes, list):
        raise ValueError("delivery expected_routes mismatch")
    route_lookup = {route_key(period, adjustment): (period, adjustment)
                    for period, adjustment in EXPECTED_ROUTES}
    try:
        expected_pairs = [route_lookup[name] for name in expected_routes]
    except (KeyError, TypeError):
        raise ValueError("delivery expected_routes mismatch")
    ordered_routes = _task_routes(manifest.get("task_kind"), set(expected_pairs))
    if expected_pairs != list(ordered_routes):
        raise ValueError("delivery expected_routes mismatch")
    expected_set = set(ordered_routes)
    if set(coverage_by_route) != expected_set:
        raise ValueError("delivery coverage routes differ from expected routes")
    entries = manifest.get("files")
    if not isinstance(entries, list) or len(entries) != len(ordered_routes):
        if manifest.get("task_kind") == "DAILY":
            raise ValueError("delivery v2 requires exactly 18 route files")
        raise ValueError("delivery route file count mismatch")
    route_pairs = [(item.get("period"), item.get("adjustment")) for item in entries]
    if len(set(route_pairs)) != len(route_pairs):
        raise ValueError("delivery contains a duplicate route")
    if set(route_pairs) != expected_set:
        raise ValueError("delivery route set mismatch")
    if manifest.get("route_count") != len(ordered_routes):
        raise ValueError("delivery route_count mismatch")

    file_names = [_plain_name(item.get("file"), "route file") for item in entries]
    if len(file_names) != len(set(file_names)):
        raise ValueError("one delivery file maps to multiple routes")
    if any(item.get("shard") != 1 for item in entries):
        raise ValueError("delivery v2 supports exactly one file per route")
    actual_names = {path.name for path in root.iterdir() if path.is_file()}
    expected_names = set(file_names) | {"universe.json", "manifest.json", "manifest.sha256"}
    if actual_names != expected_names:
        raise ValueError("delivery file inventory mismatch")

    allow_duplicate_business_keys = manifest.get("task_kind") == "BACKFILL"
    rows = size = duplicate_business_keys = 0
    verified_coverages = []
    for entry, filename in zip(entries, file_names):
        path = root / filename
        if not path.is_file():
            raise ValueError("delivery route file is missing: " + filename)
        if sha256_file(path) != _sha256_text(entry.get("sha256"), "file sha256"):
            raise ValueError("delivery file SHA mismatch: " + filename)
        if path.stat().st_size != entry.get("bytes"):
            raise ValueError("delivery file byte count mismatch: " + filename)
        route = (_stream_route_evidence(
                     backend, path, filename,
                     allow_duplicate_business_keys=allow_duplicate_business_keys)
                 if callable(getattr(backend, "iter_frames", None))
                 else _frame_route_evidence(
                     _normalized(backend.read(path)), filename,
                     allow_duplicate_business_keys=allow_duplicate_business_keys))
        if route["row_count"] != entry.get("row_count"):
            raise ValueError("delivery file row count mismatch: " + filename)
        if route["schema"] != entry.get("schema"):
            raise ValueError("delivery file schema mismatch: " + filename)
        stored_duplicates = int(entry.get("duplicate_business_keys", 0))
        if route["duplicate_business_keys"] != stored_duplicates:
            raise ValueError("delivery duplicate count mismatch: " + filename)
        if int(entry.get("current_row_count", route["row_count"] - stored_duplicates)) != (
                route["row_count"] - stored_duplicates):
            raise ValueError("delivery current row count mismatch: " + filename)
        symbols = route["symbols"]
        if not set(symbols).issubset(universe_symbols):
            raise ValueError("delivery file contains a symbol outside universe: " + filename)
        if (symbols != entry.get("symbols") or
                route["first_qmt_index"] != entry.get("first_qmt_index") or
                route["last_qmt_index"] != entry.get("last_qmt_index")):
            raise ValueError("delivery symbol/time range mismatch: " + filename)
        stored_coverage = coverage_by_route[(entry["period"], entry["adjustment"])]
        verified_coverage = make_route_coverage(
            entry["period"], entry["adjustment"], universe["symbols"], symbols,
            stored_coverage.get("empty_symbols"),
            stored_coverage.get("missing_symbols"), row_count=route["row_count"],
        )
        if dict(stored_coverage) != verified_coverage:
            raise ValueError("delivery coverage count or digest mismatch: " + filename)
        verified_coverages.append(verified_coverage)
        if not _numeric_summary_matches(
            route["numeric_summary"], entry.get("numeric_summary")
        ):
            raise ValueError("delivery numeric summary mismatch: " + filename)
        rows += route["row_count"]
        duplicate_business_keys += route["duplicate_business_keys"]
        size += path.stat().st_size

    totals = {"files": len(ordered_routes), "rows": rows, "bytes": size}
    if manifest.get("totals") != totals:
        raise ValueError("delivery totals mismatch")
    if (manifest.get("file_count") != len(ordered_routes) or manifest.get("row_count") != rows or
            manifest.get("byte_count") != size):
        raise ValueError("delivery top-level totals mismatch")
    current_row_count = rows - duplicate_business_keys
    if int(manifest.get("duplicate_business_keys", 0)) != duplicate_business_keys:
        raise ValueError("delivery top-level duplicate count mismatch")
    if int(manifest.get("current_row_count", rows)) != current_row_count:
        raise ValueError("delivery top-level current row count mismatch")
    run_coverage = aggregate_run_coverage(universe["symbols"], verified_coverages)
    return {
        "delivery_version": CONTRACT_V3,
        "run_id": manifest["run_id"],
        "target_date": target,
        "collection_completed_at": collected_at,
        "universe_snapshot_id": manifest["universe_snapshot_id"],
        "universe_sha256": manifest["universe_sha256"],
        "route_count": len(ordered_routes),
        "file_count": len(ordered_routes),
        "row_count": rows,
        "current_row_count": current_row_count,
        "duplicate_business_keys": duplicate_business_keys,
        "byte_count": size,
        "manifest_sha256": actual_manifest_sha,
        "coverage": run_coverage,
        "route_coverages": verified_coverages,
        "validation_status": "VALIDATION_PASS",
        "clickhouse_import_eligibility": "ELIGIBLE_FOR_CLICKHOUSE_DAILY_IMPORT",
    }


def _frame_route_evidence(frame, filename: str,
                          allow_duplicate_business_keys: bool = False) -> dict[str, Any]:
    duplicate_business_keys = int(frame.duplicated(list(KEY_COLUMNS)).sum())
    if duplicate_business_keys and not allow_duplicate_business_keys:
        raise ValueError("delivery duplicate business key: " + filename)
    symbols = sorted(frame["qmt_symbol"].dropna().astype(str).unique().tolist())
    indexes = frame["qmt_index"].dropna().astype(str)
    return {
        "row_count": len(frame),
        "schema": schema_of(frame),
        "symbols": symbols,
        "first_qmt_index": None if indexes.empty else indexes.min(),
        "last_qmt_index": None if indexes.empty else indexes.max(),
        "duplicate_business_keys": duplicate_business_keys,
        "numeric_summary": _numeric_summary(frame),
    }


def _stream_route_evidence(backend, path: Path, filename: str,
                           allow_duplicate_business_keys: bool = False) -> dict[str, Any]:
    row_count = 0
    route_schema = None
    symbols: set[str] = set()
    seen_keys: set[tuple[object, object]] = set()
    duplicate_business_keys = 0
    first_index = last_index = None
    numeric_parts: dict[str, list[Any]] = {
        column: [] for column in CRITICAL_NUMERIC
    }
    for raw_batch in backend.iter_frames(path, DELIVERY_VALIDATION_BATCH_ROWS):
        batch = _normalized(raw_batch)
        batch_schema = schema_of(batch)
        if route_schema is None:
            route_schema = batch_schema
        elif route_schema != batch_schema:
            raise ValueError("delivery file schema mismatch: " + filename)
        row_count += len(batch)
        for symbol, qmt_index in batch.loc[:, list(KEY_COLUMNS)].itertuples(
            index=False, name=None
        ):
            key = (_nullable_text(symbol), _nullable_text(qmt_index))
            if key in seen_keys:
                duplicate_business_keys += 1
            seen_keys.add(key)
        symbol_values = batch["qmt_symbol"].dropna().astype(str)
        symbols.update(symbol_values.tolist())
        indexes = batch["qmt_index"].dropna().astype(str)
        if not indexes.empty:
            batch_first, batch_last = indexes.min(), indexes.max()
            first_index = batch_first if first_index is None else min(
                first_index, batch_first
            )
            last_index = batch_last if last_index is None else max(
                last_index, batch_last
            )
        for column in CRITICAL_NUMERIC:
            if column in batch:
                numeric_parts[column].append(batch[column].copy())
    if duplicate_business_keys and not allow_duplicate_business_keys:
        raise ValueError("delivery duplicate business key: " + filename)
    numeric_frame = pd.DataFrame({
        column: (pd.concat(parts, ignore_index=True)
                 if parts else pd.Series(dtype="float64"))
        for column, parts in numeric_parts.items()
        if parts or route_schema is not None
        and column in {item["name"] for item in route_schema}
    })
    return {
        "row_count": row_count,
        "schema": route_schema or [],
        "symbols": sorted(symbols),
        "first_qmt_index": first_index,
        "last_qmt_index": last_index,
        "duplicate_business_keys": duplicate_business_keys,
        "numeric_summary": _numeric_summary(numeric_frame),
    }


def _nullable_text(value: object) -> str | None:
    return None if pd.isna(value) else str(value)


def _numeric_summary_matches(actual: object, expected: object) -> bool:
    if not isinstance(actual, Mapping) or not isinstance(expected, Mapping):
        return False
    if set(actual) != set(expected):
        return False
    for column, actual_values in actual.items():
        expected_values = expected.get(column)
        if not isinstance(actual_values, Mapping) or not isinstance(
            expected_values, Mapping
        ):
            return False
        if actual_values.get("non_null") != expected_values.get("non_null"):
            return False
        for metric in ("sum", "min", "max"):
            left, right = actual_values.get(metric), expected_values.get(metric)
            if left is None or right is None:
                if left is not right:
                    return False
                continue
            left, right = float(left), float(right)
            tolerance = 8 * max(math.ulp(left), math.ulp(right))
            if not math.isclose(left, right, rel_tol=0.0, abs_tol=tolerance):
                return False
    return True


def _validate_universe(
    universe: Mapping[str, Any], manifest: Mapping[str, Any], target: str
) -> None:
    if universe.get("contract") != UNIVERSE_CONTRACT or universe.get("schema_version") != 1:
        raise ValueError("universe contract mismatch")
    symbols = universe.get("symbols")
    if not isinstance(symbols, list):
        raise ValueError("universe symbols must be a list")
    digest = canonical_universe_sha256(symbols)
    if universe.get("symbol_count") != len(symbols):
        raise ValueError("universe symbol_count mismatch")
    if universe.get("universe_sha256") != digest:
        raise ValueError("universe SHA mismatch")
    if manifest.get("universe_sha256") != digest:
        raise ValueError("manifest universe SHA mismatch")
    effective_date = _target_date(target)
    if universe.get("effective_date") != effective_date.isoformat():
        raise ValueError("universe effective_date mismatch")
    expected_id = universe_snapshot_id(effective_date, digest)
    if universe.get("source") == "backfill":
        expected_id = "backfill_" + expected_id
    if universe.get("universe_snapshot_id") != expected_id:
        raise ValueError("universe snapshot ID is not canonical")
    if manifest.get("universe_snapshot_id") != universe.get("universe_snapshot_id"):
        raise ValueError("manifest and universe snapshot ID mismatch")
    generated_at = utc_milliseconds(universe.get("generated_at"), "universe generated_at")
    if generated_at != universe.get("generated_at"):
        raise ValueError("universe generated_at is not canonical UTC milliseconds")
    source_entries = universe.get("sources")
    if not isinstance(source_entries, list) or any(
        not isinstance(item, Mapping) or not isinstance(item.get("name"), str)
        for item in source_entries
    ):
        raise ValueError("universe sector evidence is invalid")
    derive_universe_members(symbols, universe.get("source"), source_entries)


def _plain_name(value: object, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{name} must be a non-empty relative file name")
    if value in {".", ".."} or "/" in value or "\\" in value or ":" in value:
        raise ValueError(f"{name} must be a plain delivery-relative file name")
    return value


def _target_date(value: str) -> date:
    try:
        return datetime.strptime(value, "%Y%m%d").date()
    except (TypeError, ValueError) as exc:
        raise ValueError("target_trade_date must be YYYYMMDD") from exc


def _required_text(value: Mapping[str, Any], name: str) -> str:
    item = value.get(name)
    if not isinstance(item, str) or not item:
        raise ValueError(f"{name} is required")
    return item


def _sha256_text(value: object, name: str) -> str:
    if not isinstance(value, str) or not _SHA256_RE.fullmatch(value):
        raise ValueError(f"{name} must be 64 lowercase hexadecimal characters")
    return value
