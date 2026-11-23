"""Normalize a QMT built-in 24-route probe into the shared K-line contract."""

from __future__ import annotations

import csv
import hashlib
import json
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Mapping
from zoneinfo import ZoneInfo

from historical.eastmoney_kline.domain.kline_schema import ADJUSTMENTS, PERIODS
from historical.eastmoney_kline.domain.kline_write_contract import (
    expected_interval_minutes,
    qualified_table_name,
    revision_from_fetched_at,
    source_dataset_id,
    validate_write_row,
)

SOURCE_ENDPOINT = "qmt:get_market_data_ex"
SOURCE_FIELDS_VERSION = "qmt-kline-v1"
EXPECTED_COLUMNS = (
    "qmt_index",
    "amount",
    "close",
    "high",
    "low",
    "open",
    "openInterest",
    "preClose",
    "settelementPrice",
    "stime",
    "suspendFlag",
    "time",
    "volume",
)
_SHANGHAI = ZoneInfo("Asia/Shanghai")


def normalize_probe_directory(
    directory: Path,
    *,
    fetched_at: datetime,
    ingested_at: datetime,
    is_final: bool,
) -> dict[str, tuple[dict[str, object], ...]]:
    """Verify and normalize all 24 files, grouped by qualified target table."""
    _require_aware(fetched_at, "fetched_at")
    _require_aware(ingested_at, "ingested_at")
    manifest_path = directory / "manifest.json"
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("probe manifest is not readable JSON") from exc
    if not isinstance(manifest, dict) or manifest.get("source") != "qmt_builtin":
        raise ValueError("manifest source must be qmt_builtin")

    combinations = manifest.get("combinations")
    if not isinstance(combinations, list):
        raise ValueError("manifest combinations must be a list")
    expected_routes = {(period, adjustment) for period in dict(PERIODS) for adjustment in ADJUSTMENTS}
    actual_routes = {
        (entry.get("period"), entry.get("adjustment"))
        for entry in combinations
        if isinstance(entry, dict)
    }
    if len(combinations) != 24 or actual_routes != expected_routes:
        raise ValueError("manifest must contain each of the 24 routes exactly once")

    symbol = _required_text(manifest, "symbol")
    grouped: dict[str, tuple[dict[str, object], ...]] = {}
    for entry in combinations:
        assert isinstance(entry, dict)
        rows = _normalize_file(
            directory=directory,
            manifest=manifest,
            entry=entry,
            symbol=symbol,
            fetched_at=fetched_at,
            ingested_at=ingested_at,
            is_final=is_final,
        )
        table = qualified_table_name(
            _required_text(entry, "period"), _required_text(entry, "adjustment")
        )
        grouped[table] = rows
    return grouped


def _normalize_file(
    *,
    directory: Path,
    manifest: Mapping[str, object],
    entry: Mapping[str, object],
    symbol: str,
    fetched_at: datetime,
    ingested_at: datetime,
    is_final: bool,
) -> tuple[dict[str, object], ...]:
    if entry.get("status") != "ok":
        raise ValueError("every QMT combination must have status=ok")
    period = _required_text(entry, "period")
    adjustment = _required_text(entry, "adjustment")
    file_name = _required_text(entry, "file")
    if Path(file_name).name != file_name:
        raise ValueError("manifest file must be a plain file name")
    raw = (directory / file_name).read_bytes()
    file_hash = hashlib.sha256(raw).hexdigest()
    if file_hash != _required_text(entry, "sha256"):
        raise ValueError(f"QMT CSV SHA-256 mismatch: {file_name}")

    text = raw.decode("utf-8-sig")
    reader = csv.DictReader(text.splitlines())
    if tuple(reader.fieldnames or ()) != EXPECTED_COLUMNS:
        raise ValueError(f"unexpected QMT columns: {file_name}")
    raw_rows = list(reader)
    if entry.get("row_count") != len(raw_rows) or not raw_rows:
        raise ValueError(f"QMT row count mismatch: {file_name}")

    exchange = symbol.rsplit(".", 1)[-1]
    manifest_id = (
        f"qmt-probe/{_required_text(manifest, 'start')}/"
        f"{_required_text(manifest, 'end')}/{symbol}/{period}/{adjustment}/{file_hash}"
    )
    revision = revision_from_fetched_at(fetched_at, manifest_id)
    rows: list[dict[str, object]] = []
    for raw_row in raw_rows:
        if raw_row["qmt_index"] != raw_row["stime"]:
            raise ValueError("QMT qmt_index and stime disagree")
        bar_start = datetime.fromtimestamp(
            int(raw_row["time"]) / 1000, tz=timezone.utc
        ).astimezone(_SHANGHAI)
        row: dict[str, object] = {
            "source": "qmt",
            "source_dataset_id": source_dataset_id("qmt", period, adjustment),
            "asset_class": "stock",
            "exchange": exchange,
            "symbol": symbol,
            "provider_security_id": symbol,
            "bar_period": period,
            "interval_minutes": expected_interval_minutes(period),
            "adjustment": adjustment,
            "trade_date": bar_start.date(),
            "bar_start": bar_start,
            "provider_bar_time": raw_row["qmt_index"],
            "open": _decimal(raw_row["open"], "open"),
            "high": _decimal(raw_row["high"], "high"),
            "low": _decimal(raw_row["low"], "low"),
            "close": _decimal(raw_row["close"], "close"),
            "volume": _decimal(raw_row["volume"], "volume"),
            "amount": _decimal(raw_row["amount"], "amount"),
            "amplitude_pct": None,
            "change_pct": None,
            "change_amount": None,
            "turnover_pct": None,
            "pre_close": _decimal(raw_row["preClose"], "preClose"),
            "volume_unit": "lot",
            "amount_unit": "CNY",
            "is_final": int(is_final),
            "quality_status": "valid" if raw_row["suspendFlag"] == "0" else "suspended",
            "source_endpoint": SOURCE_ENDPOINT,
            "source_fields_version": SOURCE_FIELDS_VERSION,
            "source_row_hash": _row_hash(raw_row, period, adjustment),
            "manifest_id": manifest_id,
            "source_fetched_at": fetched_at,
            "ingested_at": ingested_at,
            "revision": revision,
        }
        validate_write_row(row)
        rows.append(row)
    return tuple(rows)


def _row_hash(row: Mapping[str, str], period: str, adjustment: str) -> str:
    evidence = {"period": period, "adjustment": adjustment, "row": dict(row)}
    canonical = json.dumps(evidence, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _decimal(value: object, name: str) -> Decimal:
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"{name} must be decimal text") from exc
    if not parsed.is_finite():
        raise ValueError(f"{name} must be finite")
    return parsed


def _required_text(value: Mapping[str, object], name: str) -> str:
    item = value.get(name)
    if not isinstance(item, str) or not item.strip():
        raise ValueError(f"manifest {name} is required")
    return item


def _require_aware(value: datetime, name: str) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")

