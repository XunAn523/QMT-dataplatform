"""Manual disposable-table probe for the real DAILY ClickHouse HTTP transport.

This module never creates or drops tables and never runs ClickHouseDailyAdapter.
Each phase writes only one of three fixed compatibility tables.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Mapping, Sequence
from zoneinfo import ZoneInfo

from .clickhouse_daily_adapter import (
    LEDGER_COLUMNS,
    RAW_COLUMNS,
    SYNC_SETTINGS,
    UNIVERSE_COLUMNS,
    ClickHouseConfig,
    ClickHouseTransport,
    ClickHouseTransportError,
    HttpxClickHouseTransport,
)
from ..delivery.delivery_v2 import EXPECTED_ROUTE_NAMES


RAW_COMPAT_TABLE = "qmt_adapter_compat_raw_tmp"
LEDGER_COMPAT_TABLE = "qmt_adapter_compat_ledger_tmp"
UNIVERSE_COMPAT_TABLE = "qmt_adapter_compat_universe_tmp"
COMPAT_TABLES = (RAW_COMPAT_TABLE, LEDGER_COMPAT_TABLE, UNIVERSE_COMPAT_TABLE)

_SHANGHAI = ZoneInfo("Asia/Shanghai")
_RUN_ID = "COMPAT_TEST_RUN_20260831"
_SNAPSHOT_ID = "COMPAT_TEST_UNIVERSE_20260831"
_MANIFEST_HASH = "b" * 64
_UNIVERSE_HASH = "d" * 64


class CompatibilityProbeError(RuntimeError):
    pass


def raw_compat_row() -> dict[str, object]:
    row = {
        "symbol": "TEST000001",
        "provider_symbol": "TEST000001.SZ",
        "exchange": "SZ",
        "period": "1m",
        "adjustment": "none",
        "qmt_dividend_type": "none",
        "trade_date": date(2026, 8, 31),
        "bar_time": datetime(2026, 8, 31, 9, 31, tzinfo=_SHANGHAI),
        "qmt_time_ms": 1788139860000,
        "qmt_index": "compatibility-test",
        "qmt_stime": "compatibility-test",
        "open": Decimal("123456.1234567890123456"),
        "high": Decimal("123456.2234567890123456"),
        "low": Decimal("123456.0234567890123456"),
        "close": Decimal("123456.1934567890123456"),
        "pre_close": Decimal("123455.9999999999999999"),
        "volume": 9876543210123,
        "amount": Decimal("28048631280.123456"),
        "open_interest": 1234567890,
        "settlement_price": Decimal("123456.1111111111111111"),
        "suspend_flag": -7,
        "is_final": 1,
        "quality_status": "COMPAT_TEST",
        "schema_version": 1,
        "source_row_hash": "a" * 64,
        "run_id": _RUN_ID,
        "universe_snapshot_id": _SNAPSHOT_ID,
        "manifest_sha256": _MANIFEST_HASH,
        "source_file": "COMPATIBILITY_TEST.parquet",
        "source_file_sha256": "c" * 64,
        "collected_at": datetime(2026, 8, 31, 1, 32, 12, 345000, tzinfo=timezone.utc),
        "ingested_at": datetime(2026, 8, 31, 1, 33, 45, 678000, tzinfo=timezone.utc),
        "revision": 1844674407370955161,
    }
    if tuple(row) != RAW_COLUMNS:
        raise AssertionError("compat Raw row is not the production 33-column order")
    return row


def ledger_compat_row() -> dict[str, object]:
    routes = list(EXPECTED_ROUTE_NAMES)
    row = {
        "run_id": _RUN_ID,
        "state_version": 1,
        "state": "COMPAT_TEST",
        "recorded_at": datetime(2026, 8, 31, 1, 34, 56, 789000, tzinfo=timezone.utc),
        "task_kind": "COMPAT_TEST",
        "frequency": "DAILY",
        "target_date": date(2026, 8, 31),
        "manifest_sha256": _MANIFEST_HASH,
        "universe_snapshot_id": _SNAPSHOT_ID,
        "expected_route_count": 18,
        "actual_route_count": 18,
        "expected_routes": routes,
        "actual_routes": routes,
        "file_count": 18,
        "row_count": 36,
        "byte_count": 123456,
        "schema_version": 2,
        "nonempty_symbol_count": 2,
        "empty_symbol_count": 0,
        "missing_symbol_count": 0,
        "duplicate_key_count": 0,
        "route_metrics": '{"COMPAT_TEST":true}',
        "validation_result": "COMPAT_TEST",
        "validation_details": "COMPATIBILITY_TEST",
        "error_message": "",
    }
    if tuple(row) != LEDGER_COLUMNS:
        raise AssertionError("compat ledger row is not the production column order")
    return row


def universe_compat_rows() -> list[dict[str, object]]:
    rows = []
    for symbol in ("TEST000001.SZ", "TEST000002.SH"):
        rows.append({
            "universe_snapshot_id": _SNAPSHOT_ID,
            "effective_date": date(2026, 8, 31),
            "generated_at": datetime(
                2026, 8, 31, 1, 30, 0, 123000, tzinfo=timezone.utc
            ),
            "source_sector": "COMPAT_TEST",
            "symbol": symbol,
            "exchange": symbol.rsplit(".", 1)[1],
            "universe_sha256": _UNIVERSE_HASH,
            "is_active": 1,
        })
    if any(tuple(row) != UNIVERSE_COLUMNS for row in rows):
        raise AssertionError("compat universe rows are not in production column order")
    return rows


def run_raw_probe(transport: ClickHouseTransport, database: str) -> dict[str, object]:
    table = _qualified(database, RAW_COMPAT_TABLE)
    _require_empty(transport, table, "symbol", "TEST000001")
    expected = raw_compat_row()
    transport.insert_rows(table, RAW_COLUMNS, [expected], settings=SYNC_SETTINGS)
    rows = transport.query_rows(
        "SELECT *, toTypeName(open) AS open_type, toTypeName(amount) AS amount_type, "
        "toUnixTimestamp(bar_time) * 1000 AS bar_time_ms, "
        "toUnixTimestamp64Milli(collected_at) AS collected_at_ms, "
        "toUnixTimestamp64Milli(ingested_at) AS ingested_at_ms "
        f"FROM {table} WHERE symbol = {{symbol:String}} FORMAT JSONEachRow",
        {"symbol": "TEST000001"},
    )
    if len(rows) != 1:
        raise CompatibilityProbeError("Raw immediate readback did not return exactly one row")
    actual = rows[0]
    for name in ("open", "high", "low", "close", "pre_close", "settlement_price", "amount"):
        if actual[name] != expected[name] or not isinstance(actual[name], Decimal):
            raise CompatibilityProbeError(f"Raw Decimal precision mismatch: {name}")
    expected_ms = {
        "bar_time_ms": int(expected["bar_time"].timestamp() * 1000),
        "collected_at_ms": int(expected["collected_at"].timestamp() * 1000),
        "ingested_at_ms": int(expected["ingested_at"].timestamp() * 1000),
    }
    for name, value in expected_ms.items():
        if int(actual[name]) != value:
            raise CompatibilityProbeError(f"Raw timestamp mismatch: {name}")
    if actual["open_type"] != "Decimal(38, 16)" or actual["amount_type"] != "Decimal(18, 6)":
        raise CompatibilityProbeError("Raw Decimal server type mismatch")
    for name in ("source_row_hash", "manifest_sha256", "source_file_sha256"):
        if actual[name] != expected[name] or len(actual[name]) != 64:
            raise CompatibilityProbeError(f"Raw FixedString mismatch: {name}")
    return {"phase": "raw", "status": "PASS", "rows": 1,
            "synchronous_insert_visibility": "VERIFIED"}


def run_ledger_probe(transport: ClickHouseTransport, database: str) -> dict[str, object]:
    table = _qualified(database, LEDGER_COMPAT_TABLE)
    _require_empty(transport, table, "run_id", _RUN_ID)
    expected = ledger_compat_row()
    transport.insert_rows(table, LEDGER_COLUMNS, [expected], settings=SYNC_SETTINGS)
    rows = transport.query_rows(
        f"SELECT * FROM {table} WHERE run_id = {{run_id:String}} FORMAT JSONEachRow",
        {"run_id": _RUN_ID},
    )
    if len(rows) != 1:
        raise CompatibilityProbeError("ledger immediate readback did not return one row")
    if rows[0]["expected_routes"] != expected["expected_routes"]:
        raise CompatibilityProbeError("ledger expected_routes Array(String) mismatch")
    if rows[0]["actual_routes"] != expected["actual_routes"]:
        raise CompatibilityProbeError("ledger actual_routes Array(String) mismatch")
    return {"phase": "ledger", "status": "PASS", "rows": 1,
            "array_string": "VERIFIED"}


def run_universe_probe(transport: ClickHouseTransport, database: str) -> dict[str, object]:
    table = _qualified(database, UNIVERSE_COMPAT_TABLE)
    _require_empty(transport, table, "universe_snapshot_id", _SNAPSHOT_ID)
    expected = universe_compat_rows()
    transport.insert_rows(table, UNIVERSE_COLUMNS, expected, settings=SYNC_SETTINGS)
    rows = transport.query_rows(
        f"SELECT *, toUnixTimestamp64Milli(generated_at) AS generated_at_ms "
        f"FROM {table} WHERE universe_snapshot_id = "
        "{snapshot_id:String} ORDER BY symbol FORMAT JSONEachRow",
        {"snapshot_id": _SNAPSHOT_ID},
    )
    if len(rows) != 2 or [row["symbol"] for row in rows] != [
        "TEST000001.SZ", "TEST000002.SH"
    ]:
        raise CompatibilityProbeError("universe multi-row readback mismatch")
    if any(row["universe_sha256"] != _UNIVERSE_HASH for row in rows):
        raise CompatibilityProbeError("universe FixedString mismatch")
    expected_ms = int(expected[0]["generated_at"].timestamp() * 1000)
    if any(int(row["generated_at_ms"]) != expected_ms for row in rows):
        raise CompatibilityProbeError("universe generated_at millisecond mismatch")
    return {"phase": "universe", "status": "PASS", "rows": 2}


def run_error_probe(
    transport: ClickHouseTransport, database: str, password: str
) -> dict[str, object]:
    try:
        transport.query_rows(
            f"SELECT * FROM {database}.qmt_adapter_compat_definitely_missing "
            "FORMAT JSONEachRow",
            {},
        )
    except ClickHouseTransportError as exc:
        if password and password in str(exc):
            raise CompatibilityProbeError("transport error leaked password") from exc
        return {"phase": "error", "status": "PASS",
                "error_mapping": "ClickHouseTransportError"}
    raise CompatibilityProbeError("intentional missing-table query unexpectedly succeeded")


def _require_empty(
    transport: ClickHouseTransport, table: str, key: str, value: str
) -> None:
    rows = transport.query_rows(
        f"SELECT count() AS row_count FROM {table} WHERE {key} = "
        f"{{value:String}} FORMAT JSONEachRow",
        {"value": value},
    )
    if len(rows) != 1 or int(rows[0]["row_count"]) != 0:
        raise CompatibilityProbeError("compat table is not empty for this probe identity")


def _qualified(database: str, table: str) -> str:
    if not database.replace("_", "").isalnum() or table not in COMPAT_TABLES:
        raise ValueError("compat SQL identifier is not approved")
    return f"{database}.{table}"


def config_from_environment() -> ClickHouseConfig:
    required = (
        "CLICKHOUSE_URL", "CLICKHOUSE_DATABASE", "CLICKHOUSE_USER",
        "CLICKHOUSE_PASSWORD",
    )
    missing = [name for name in required if name not in os.environ]
    if missing:
        raise CompatibilityProbeError("missing required environment variables: " + ", ".join(missing))
    return ClickHouseConfig(
        base_url=os.environ["CLICKHOUSE_URL"],
        database=os.environ["CLICKHOUSE_DATABASE"],
        username=os.environ["CLICKHOUSE_USER"],
        password=os.environ["CLICKHOUSE_PASSWORD"],
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="QMT DAILY disposable ClickHouse transport probe")
    parser.add_argument("--phase", required=True, choices=("raw", "ledger", "universe", "error"))
    args = parser.parse_args(argv)
    config = config_from_environment()
    transport = HttpxClickHouseTransport(config)
    try:
        functions = {
            "raw": lambda: run_raw_probe(transport, config.database),
            "ledger": lambda: run_ledger_probe(transport, config.database),
            "universe": lambda: run_universe_probe(transport, config.database),
            "error": lambda: run_error_probe(transport, config.database, config.password),
        }
        result = functions[args.phase]()
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        return 0
    finally:
        transport.close()


if __name__ == "__main__":
    raise SystemExit(main())
