"""Write contract shared by QMT history and future Eastmoney writers."""

from __future__ import annotations

import hashlib
import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Mapping

from .kline_schema import ADJUSTMENTS, COLUMNS, DATABASE, PERIODS

SOURCES = frozenset({"eastmoney", "qmt"})
INSERT_COLUMNS = tuple(name for name, _data_type in COLUMNS)
_PERIOD_TO_TABLE_TOKEN = dict(PERIODS)
_INTERVAL_MINUTES = {"1m": 1, "5m": 5, "15m": 15, "30m": 30, "60m": 60}
_SYMBOL_RE = re.compile(r"^[0-9]{6}\.(SH|SZ|BJ)$")
_HASH_RE = re.compile(r"^[0-9a-f]{64}$")
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def source_dataset_id(source: str, period: str, adjustment: str) -> str:
    _validate_route(source, period, adjustment)
    return f"{source}.stock.{period}.{adjustment}"


def qualified_table_name(period: str, adjustment: str) -> str:
    _validate_route("eastmoney", period, adjustment)
    return f"{DATABASE}.stock_kline_{_PERIOD_TO_TABLE_TOKEN[period]}_{adjustment}"


def expected_interval_minutes(period: str) -> int | None:
    if period not in _PERIOD_TO_TABLE_TOKEN:
        raise ValueError(f"unsupported period: {period}")
    return _INTERVAL_MINUTES.get(period)


def revision_from_fetched_at(fetched_at: datetime, manifest_id: str) -> int:
    if fetched_at.tzinfo is None or fetched_at.utcoffset() is None:
        raise ValueError("source_fetched_at must be timezone-aware")
    if not manifest_id.strip():
        raise ValueError("manifest_id is required")
    delta = fetched_at.astimezone(timezone.utc) - _EPOCH
    epoch_milliseconds = (
        delta.days * 86_400_000
        + delta.seconds * 1_000
        + delta.microseconds // 1_000
    )
    tie_breaker = int.from_bytes(hashlib.sha256(manifest_id.encode()).digest()[:4], "big") % 1000
    return epoch_milliseconds * 1000 + tie_breaker


def validate_write_row(row: Mapping[str, object]) -> str:
    missing = [name for name in INSERT_COLUMNS if name not in row]
    extra = sorted(set(row) - set(INSERT_COLUMNS))
    if missing or extra:
        raise ValueError(f"row columns mismatch; missing={missing}, extra={extra}")

    source = _required_text(row, "source")
    period = _required_text(row, "bar_period")
    adjustment = _required_text(row, "adjustment")
    _validate_route(source, period, adjustment)
    expected_dataset = source_dataset_id(source, period, adjustment)
    if row["source_dataset_id"] != expected_dataset:
        raise ValueError(f"source_dataset_id must be {expected_dataset}")
    if row["asset_class"] != "stock":
        raise ValueError("asset_class must be stock")

    symbol = _required_text(row, "symbol")
    if not _SYMBOL_RE.fullmatch(symbol):
        raise ValueError("symbol must look like 688449.SH")
    exchange = _required_text(row, "exchange")
    if exchange != symbol.rsplit(".", 1)[1]:
        raise ValueError("exchange must match the symbol suffix")
    _required_text(row, "provider_security_id")

    interval = expected_interval_minutes(period)
    if row["interval_minutes"] != interval:
        raise ValueError(f"interval_minutes must be {interval!r} for {period}")
    trade_date = row["trade_date"]
    bar_start = row["bar_start"]
    if not isinstance(trade_date, date) or isinstance(trade_date, datetime):
        raise ValueError("trade_date must be a date")
    if not isinstance(bar_start, datetime) or bar_start.utcoffset() != timedelta(hours=8):
        raise ValueError("bar_start must be an Asia/Shanghai-aware datetime")
    if bar_start.date() != trade_date:
        raise ValueError("trade_date must match bar_start date")

    _validate_ohlc(row)
    if row["is_final"] not in {0, 1}:
        raise ValueError("is_final must be 0 or 1")
    for name in (
        "provider_bar_time",
        "volume_unit",
        "amount_unit",
        "quality_status",
        "source_endpoint",
        "source_fields_version",
        "manifest_id",
    ):
        _required_text(row, name)
    if not _HASH_RE.fullmatch(_required_text(row, "source_row_hash")):
        raise ValueError("source_row_hash must be 64 lowercase hexadecimal characters")

    fetched_at = row["source_fetched_at"]
    ingested_at = row["ingested_at"]
    if not isinstance(fetched_at, datetime) or fetched_at.tzinfo is None:
        raise ValueError("source_fetched_at must be timezone-aware")
    if not isinstance(ingested_at, datetime) or ingested_at.tzinfo is None:
        raise ValueError("ingested_at must be timezone-aware")
    expected_revision = revision_from_fetched_at(fetched_at, str(row["manifest_id"]))
    if row["revision"] != expected_revision:
        raise ValueError(f"revision must be {expected_revision}")

    return qualified_table_name(period, adjustment)


def _validate_route(source: str, period: str, adjustment: str) -> None:
    if source not in SOURCES:
        raise ValueError(f"unsupported source: {source}")
    if period not in _PERIOD_TO_TABLE_TOKEN:
        raise ValueError(f"unsupported period: {period}")
    if adjustment not in ADJUSTMENTS:
        raise ValueError(f"unsupported adjustment: {adjustment}")


def _required_text(row: Mapping[str, object], name: str) -> str:
    value = row[name]
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} is required")
    return value


def _validate_ohlc(row: Mapping[str, object]) -> None:
    try:
        open_price = Decimal(str(row["open"]))
        high = Decimal(str(row["high"]))
        low = Decimal(str(row["low"]))
        close = Decimal(str(row["close"]))
    except Exception as exc:
        raise ValueError("OHLC values must be decimal-compatible") from exc
    if min(open_price, high, low, close) <= 0:
        raise ValueError("OHLC values must be positive")
    if high < max(open_price, close) or low > min(open_price, close) or high < low:
        raise ValueError("OHLC relationship is invalid")

