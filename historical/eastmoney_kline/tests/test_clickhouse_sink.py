from __future__ import annotations

import json
from datetime import date, datetime, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import httpx
import pytest

from historical.eastmoney_kline.adapters.clickhouse_sink import ClickHouseHttpSink, ClickHouseWriteError
from historical.eastmoney_kline.domain.kline_write_contract import (
    INSERT_COLUMNS,
    revision_from_fetched_at,
    source_dataset_id,
)


def _row(*, period: str = "1m") -> dict[str, object]:
    fetched_at = datetime(2026, 8, 21, 7, 41, 53, 447000, tzinfo=timezone.utc)
    manifest_id = f"2026-08-21/688449.SH/{period}/none/eastmoney"
    interval = {"1m": 1, "5m": 5}[period]
    return {
        "source": "eastmoney",
        "source_dataset_id": source_dataset_id("eastmoney", period, "none"),
        "asset_class": "stock",
        "exchange": "SH",
        "symbol": "688449.SH",
        "provider_security_id": "1.688449",
        "bar_period": period,
        "interval_minutes": interval,
        "adjustment": "none",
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
        "source_endpoint": "eastmoney:kline",
        "source_fields_version": "eastmoney-f51-f61-v1",
        "source_row_hash": "a" * 64,
        "manifest_id": manifest_id,
        "source_fetched_at": fetched_at,
        "ingested_at": datetime(2026, 8, 21, 8, 0, tzinfo=timezone.utc),
        "revision": revision_from_fetched_at(fetched_at, manifest_id),
    }


def _client(handler) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler), trust_env=False)


def test_insert_rows_posts_exact_contract_as_json_each_row() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200)

    row = _row()
    result = ClickHouseHttpSink("http://clickhouse:8123", client=_client(handler)).insert_rows([row, row])

    assert result.table == "m1_eastmoney.stock_kline_1m_none"
    assert result.row_count == 2
    request = seen[0]
    assert request.url.params["query"].startswith(
        "INSERT INTO m1_eastmoney.stock_kline_1m_none ("
    )
    assert request.url.params["query"].endswith("FORMAT JSONEachRow")
    payloads = [json.loads(line) for line in request.content.decode().splitlines()]
    assert len(payloads) == 2
    assert tuple(payloads[0]) == INSERT_COLUMNS
    assert payloads[0]["amount"] == "18403345.00"
    assert payloads[0]["bar_start"] == "2026-08-21 09:31:00.000"
    assert payloads[0]["source_fetched_at"] == "2026-08-21 07:41:53.447"


def test_mixed_table_batch_is_rejected_before_request() -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200)

    sink = ClickHouseHttpSink("http://clickhouse:8123", client=_client(handler))
    with pytest.raises(ValueError, match="one physical table"):
        sink.insert_rows([_row(period="1m"), _row(period="5m")])

    assert calls == 0


def test_server_error_is_classified() -> None:
    sink = ClickHouseHttpSink(
        "http://clickhouse:8123",
        client=_client(lambda _request: httpx.Response(500, text="Code: 60. Unknown table")),
    )

    with pytest.raises(ClickHouseWriteError, match="HTTP 500.*Unknown table"):
        sink.insert_rows([_row()])


def test_current_row_count_uses_fixed_view_and_query_parameters() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, text="240\n")

    count = ClickHouseHttpSink("http://clickhouse:8123", client=_client(handler)).current_row_count(
        period="1m",
        adjustment="none",
        symbol="688449.SH",
        trade_date=date(2026, 8, 21),
    )

    assert count == 240
    params = seen[0].url.params
    assert "FROM m1_eastmoney.stock_kline_1m_none_current" in params["query"]
    assert "{symbol:String}" in params["query"]
    assert params["param_symbol"] == "688449.SH"
    assert params["param_trade_date"] == "2026-08-21"

