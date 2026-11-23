from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import pytest

from historical.qmt_kline.importer.clickhouse_adapter_compat_probe import (
    LEDGER_COMPAT_TABLE,
    RAW_COMPAT_TABLE,
    UNIVERSE_COMPAT_TABLE,
    config_from_environment,
    ledger_compat_row,
    raw_compat_row,
    run_error_probe,
    run_ledger_probe,
    run_raw_probe,
    run_universe_probe,
    universe_compat_rows,
)
from historical.qmt_kline.importer.clickhouse_daily_adapter import (
    LEDGER_COLUMNS,
    RAW_COLUMNS,
    SYNC_SETTINGS,
    UNIVERSE_COLUMNS,
    ClickHouseTransportError,
    serialize_json_each_row,
)


class ProbeFakeTransport:
    def __init__(self):
        self.tables = {
            RAW_COMPAT_TABLE: [], LEDGER_COMPAT_TABLE: [], UNIVERSE_COMPAT_TABLE: []
        }
        self.events = []

    def insert_rows(self, table, columns, rows, *, settings):
        name = table.rsplit(".", 1)[1]
        self.events.append(("insert", name, tuple(columns), dict(settings)))
        self.tables[name].extend(dict(row) for row in rows)

    def query_rows(self, sql, params):
        if "qmt_adapter_compat_definitely_missing" in sql:
            raise ClickHouseTransportError("unknown compatibility table")
        name = sql.split(" FROM ", 1)[1].split()[0].rsplit(".", 1)[1]
        self.events.append(("query", name, dict(params)))
        rows = [dict(row) for row in self.tables[name]]
        if "count() AS row_count" in sql:
            key = "symbol" if "symbol =" in sql else (
                "run_id" if "run_id =" in sql else "universe_snapshot_id"
            )
            return [{"row_count": sum(row[key] == params["value"] for row in rows)}]
        if name == RAW_COMPAT_TABLE:
            rows = [row for row in rows if row["symbol"] == params["symbol"]]
            for row in rows:
                row.update(
                    open_type="Decimal(38, 16)", amount_type="Decimal(18, 6)",
                    bar_time_ms=int(row["bar_time"].timestamp() * 1000),
                    collected_at_ms=int(row["collected_at"].timestamp() * 1000),
                    ingested_at_ms=int(row["ingested_at"].timestamp() * 1000),
                )
        elif name == LEDGER_COMPAT_TABLE:
            rows = [row for row in rows if row["run_id"] == params["run_id"]]
        else:
            rows = [row for row in rows
                    if row["universe_snapshot_id"] == params["snapshot_id"]]
            rows.sort(key=lambda row: row["symbol"])
            for row in rows:
                row["generated_at_ms"] = int(row["generated_at"].timestamp() * 1000)
        return rows


def test_probe_rows_reuse_production_columns_and_cover_types():
    raw = raw_compat_row()
    assert tuple(raw) == RAW_COLUMNS and len(raw) == 33
    assert isinstance(raw["open"], Decimal) and isinstance(raw["amount"], Decimal)
    assert isinstance(raw["bar_time"], datetime)
    assert all(len(raw[name]) == 64 for name in (
        "source_row_hash", "manifest_sha256", "source_file_sha256"
    ))
    assert tuple(ledger_compat_row()) == LEDGER_COLUMNS
    assert len(ledger_compat_row()["expected_routes"]) == 18
    universe = universe_compat_rows()
    assert len(universe) == 2 and all(tuple(row) == UNIVERSE_COLUMNS for row in universe)
    assert all(len(row["universe_sha256"]) == 64 for row in universe)


def test_probe_phases_use_sync_explicit_columns_and_immediate_reads():
    fake = ProbeFakeTransport()
    assert run_raw_probe(fake, "qmt_history_dev")["status"] == "PASS"
    assert run_ledger_probe(fake, "qmt_history_dev")["array_string"] == "VERIFIED"
    assert run_universe_probe(fake, "qmt_history_dev")["rows"] == 2
    inserts = [event for event in fake.events if event[0] == "insert"]
    assert [event[2] for event in inserts] == [RAW_COLUMNS, LEDGER_COLUMNS, UNIVERSE_COLUMNS]
    assert all(event[3] == SYNC_SETTINGS for event in inserts)
    for index, event in enumerate(fake.events):
        if event[0] == "insert":
            assert fake.events[index + 1][0] == "query"


def test_probe_decimal_payload_never_uses_float():
    row = raw_compat_row()
    payload = serialize_json_each_row([row])
    assert b'"123456.1234567890123456"' in payload
    assert b'"28048631280.123456"' in payload
    assert all(not isinstance(row[name], float) for name in (
        "open", "high", "low", "close", "pre_close", "amount", "settlement_price"
    ))


def test_probe_error_mapping_and_credentials_are_not_rendered(monkeypatch, capsys):
    fake = ProbeFakeTransport()
    password = "COMPAT_SECRET_DO_NOT_PRINT"
    assert run_error_probe(fake, "qmt_history_dev", password)["status"] == "PASS"
    monkeypatch.setenv("CLICKHOUSE_URL", "http://127.0.0.1:18123")
    monkeypatch.setenv("CLICKHOUSE_DATABASE", "qmt_history_dev")
    monkeypatch.setenv("CLICKHOUSE_USER", "default")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", password)
    config = config_from_environment()
    assert config.password == password
    assert password not in capsys.readouterr().out


def test_probe_refuses_unapproved_database_identifier(monkeypatch):
    monkeypatch.setenv("CLICKHOUSE_URL", "http://127.0.0.1:18123")
    monkeypatch.setenv("CLICKHOUSE_DATABASE", "qmt_history_dev; DROP TABLE x")
    monkeypatch.setenv("CLICKHOUSE_USER", "default")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "secret")
    with pytest.raises(ValueError, match="fixed SQL identifier"):
        config_from_environment()
