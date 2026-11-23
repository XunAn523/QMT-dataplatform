from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from historical.eastmoney_kline.domain.kline_schema import COLUMNS
from historical.eastmoney_kline.domain.kline_write_contract import (
    INSERT_COLUMNS,
    qualified_table_name,
    revision_from_fetched_at,
    source_dataset_id,
    validate_write_row,
)


def _row(*, source: str = "eastmoney", period: str = "1m", adjustment: str = "none"):
    fetched_at = datetime(2026, 8, 21, 7, 41, 53, 447000, tzinfo=timezone.utc)
    manifest_id = f"2026-08-21/688449.SH/{period}/{adjustment}/{source}"
    interval = {"1m": 1, "5m": 5, "15m": 15, "30m": 30, "60m": 60}.get(period)
    row = {
        "source": source,
        "source_dataset_id": source_dataset_id(source, period, adjustment),
        "asset_class": "stock",
        "exchange": "SH",
        "symbol": "688449.SH",
        "provider_security_id": "1.688449" if source == "eastmoney" else "688449.SH",
        "bar_period": period,
        "interval_minutes": interval,
        "adjustment": adjustment,
        "trade_date": date(2026, 8, 21),
        "bar_start": datetime(2026, 8, 21, 9, 31, tzinfo=ZoneInfo("Asia/Shanghai")),
        "provider_bar_time": "2026-08-21 09:31",
        "open": Decimal("67.89"),
        "high": Decimal("69.08"),
        "low": Decimal("67.50"),
        "close": Decimal("68.64"),
        "volume": Decimal("2686"),
        "amount": Decimal("18403345.00"),
        "amplitude_pct": Decimal("2.32"),
        "change_pct": Decimal("0.65"),
        "change_amount": Decimal("0.44"),
        "turnover_pct": Decimal("0.09"),
        "pre_close": Decimal("68.20"),
        "volume_unit": "lot",
        "amount_unit": "CNY",
        "is_final": 1,
        "quality_status": "valid",
        "source_endpoint": "eastmoney:kline" if source == "eastmoney" else "qmt:history",
        "source_fields_version": "eastmoney-f51-f61-v1" if source == "eastmoney" else "qmt-v1",
        "source_row_hash": "a" * 64,
        "manifest_id": manifest_id,
        "source_fetched_at": fetched_at,
        "ingested_at": datetime(2026, 8, 21, 8, 0, tzinfo=timezone.utc),
        "revision": revision_from_fetched_at(fetched_at, manifest_id),
    }
    return row


def test_contract_uses_exact_ddl_insert_columns() -> None:
    assert INSERT_COLUMNS == tuple(name for name, _data_type in COLUMNS)


def test_all_sources_route_to_the_same_24_physical_tables() -> None:
    periods = ("1m", "5m", "15m", "30m", "60m", "1d", "1w", "1M")
    adjustments = ("none", "qfq", "hfq")

    tables = {qualified_table_name(period, adjustment) for period in periods for adjustment in adjustments}
    datasets = {
        source_dataset_id(source, period, adjustment)
        for source in ("eastmoney", "qmt")
        for period in periods
        for adjustment in adjustments
    }

    assert len(tables) == 24
    assert len(datasets) == 48


@pytest.mark.parametrize("source", ["eastmoney", "qmt"])
def test_eastmoney_and_qmt_rows_share_the_same_target(source: str) -> None:
    assert validate_write_row(_row(source=source)) == "m1_eastmoney.stock_kline_1m_none"


def test_revision_is_stable_for_replay_and_increases_with_fetch_time() -> None:
    first = datetime(2026, 8, 21, 7, 41, 53, 447000, tzinfo=timezone.utc)
    second = datetime(2026, 8, 21, 7, 41, 53, 448000, tzinfo=timezone.utc)

    assert revision_from_fetched_at(first, "manifest-a") == revision_from_fetched_at(first, "manifest-a")
    assert revision_from_fetched_at(second, "manifest-b") > revision_from_fetched_at(first, "manifest-a")


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("source_dataset_id", "eastmoney.stock.5m.none", "source_dataset_id"),
        ("interval_minutes", 5, "interval_minutes"),
        ("source_row_hash", "broken", "source_row_hash"),
        ("revision", 1, "revision"),
    ],
)
def test_contract_rejects_rows_that_would_break_routing_or_idempotency(
    field: str, value: object, message: str
) -> None:
    row = _row()
    row[field] = value

    with pytest.raises(ValueError, match=message):
        validate_write_row(row)

