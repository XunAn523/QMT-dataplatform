"""Normalize archived Eastmoney K-line JSON into the shared write contract."""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Mapping
from zoneinfo import ZoneInfo

from historical.eastmoney_kline.domain.kline_write_contract import (
    expected_interval_minutes,
    revision_from_fetched_at,
    source_dataset_id,
    validate_write_row,
)

SOURCE_ENDPOINT = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
SOURCE_FIELDS_VERSION = "eastmoney-f51-f61-v1"
_SHANGHAI = ZoneInfo("Asia/Shanghai")


def normalize_archived_response(
    *,
    raw_payload: bytes,
    manifest_entry: Mapping[str, object],
    ingested_at: datetime,
    volume_unit: str,
    amount_unit: str,
    is_final: bool,
    quality_status: str = "valid",
) -> tuple[dict[str, object], ...]:
    """Return target-date standard rows, failing on evidence or contract mismatch."""
    expected_hash = _required_text(manifest_entry, "response_sha256")
    actual_hash = hashlib.sha256(raw_payload).hexdigest()
    if actual_hash != expected_hash:
        raise ValueError("raw payload SHA-256 does not match manifest")
    if manifest_entry.get("source") != "eastmoney":
        raise ValueError("manifest source must be eastmoney")
    if not volume_unit.strip() or not amount_unit.strip():
        raise ValueError("volume_unit and amount_unit are required")
    if ingested_at.tzinfo is None or ingested_at.utcoffset() is None:
        raise ValueError("ingested_at must be timezone-aware")

    try:
        body = json.loads(raw_payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("raw payload is not valid JSON") from exc
    if not isinstance(body, dict) or body.get("rc") != 0:
        raise ValueError("source response must be an rc=0 object")
    data = body.get("data")
    if not isinstance(data, dict):
        raise ValueError("source response data must be an object")
    klines = data.get("klines")
    if not isinstance(klines, list) or not klines:
        raise ValueError("source response data.klines must be non-empty")

    symbol = _required_text(manifest_entry, "symbol")
    if str(data.get("code", "")) != symbol.split(".", 1)[0]:
        raise ValueError("source security code does not match manifest symbol")
    exchange = symbol.rsplit(".", 1)[1]
    provider_security_id = _required_text(manifest_entry, "secid")
    period = _required_text(manifest_entry, "period")
    adjustment = _required_text(manifest_entry, "adjustment")
    target_date = date.fromisoformat(_required_text(manifest_entry, "trade_date"))
    fetched_at = datetime.fromisoformat(_required_text(manifest_entry, "fetched_at"))
    if fetched_at.tzinfo is None or fetched_at.utcoffset() is None:
        raise ValueError("manifest fetched_at must be timezone-aware")
    pre_close = _optional_decimal(data.get("preKPrice"), "preKPrice")
    manifest_id = f"{target_date}/{symbol}/{period}/{adjustment}/{actual_hash}"
    revision = revision_from_fetched_at(fetched_at, manifest_id)

    rows: list[dict[str, object]] = []
    for raw_row in klines:
        if not isinstance(raw_row, str):
            raise ValueError("each source K-line row must be text")
        values = raw_row.split(",")
        if len(values) != 11:
            raise ValueError("each source K-line row must contain f51 through f61")
        bar_start = _bar_start(values[0])
        if bar_start.date() != target_date:
            continue
        row: dict[str, object] = {
            "source": "eastmoney",
            "source_dataset_id": source_dataset_id("eastmoney", period, adjustment),
            "asset_class": "stock",
            "exchange": exchange,
            "symbol": symbol,
            "provider_security_id": provider_security_id,
            "bar_period": period,
            "interval_minutes": expected_interval_minutes(period),
            "adjustment": adjustment,
            "trade_date": target_date,
            "bar_start": bar_start,
            "provider_bar_time": values[0],
            "open": _decimal(values[1], "f52/open"),
            "close": _decimal(values[2], "f53/close"),
            "high": _decimal(values[3], "f54/high"),
            "low": _decimal(values[4], "f55/low"),
            "volume": _decimal(values[5], "f56/volume"),
            "amount": _decimal(values[6], "f57/amount"),
            "amplitude_pct": _decimal(values[7], "f58/amplitude_pct"),
            "change_pct": _decimal(values[8], "f59/change_pct"),
            "change_amount": _decimal(values[9], "f60/change_amount"),
            "turnover_pct": _decimal(values[10], "f61/turnover_pct"),
            "pre_close": pre_close,
            "volume_unit": volume_unit,
            "amount_unit": amount_unit,
            "is_final": int(is_final),
            "quality_status": quality_status,
            "source_endpoint": SOURCE_ENDPOINT,
            "source_fields_version": SOURCE_FIELDS_VERSION,
            "source_row_hash": hashlib.sha256(raw_row.encode("utf-8")).hexdigest(),
            "manifest_id": manifest_id,
            "source_fetched_at": fetched_at,
            "ingested_at": ingested_at,
            "revision": revision,
        }
        validate_write_row(row)
        rows.append(row)

    expected_count = manifest_entry.get("target_row_count")
    if not isinstance(expected_count, int) or expected_count != len(rows):
        raise ValueError("normalized target row count does not match manifest")
    if not rows:
        raise ValueError("source response contains no target-date rows")
    return tuple(rows)


def _bar_start(value: str) -> datetime:
    for pattern in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(value, pattern).replace(tzinfo=_SHANGHAI)
        except ValueError:
            pass
    raise ValueError(f"unsupported provider bar time: {value}")


def _decimal(value: object, name: str) -> Decimal:
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"{name} must be decimal text") from exc
    if not parsed.is_finite():
        raise ValueError(f"{name} must be finite")
    return parsed


def _optional_decimal(value: object, name: str) -> Decimal | None:
    if value is None or value == "":
        return None
    return _decimal(value, name)


def _required_text(value: Mapping[str, object], name: str) -> str:
    item = value.get(name)
    if not isinstance(item, str) or not item.strip():
        raise ValueError(f"manifest {name} is required")
    return item

