from __future__ import annotations

import hashlib
import json
import shutil
from datetime import datetime
from pathlib import Path

import pytest

from historical.qmt_trade_records.importer import postgresql_importer as importer
from historical.qmt_trade_records.tests.test_daily_collector import (
    _account,
    _load_collector,
    _order,
    _query,
    _trade,
)


class FakeCursor:
    def __init__(self, existing=None, fail_table=None):
        self.existing = existing
        self.fail_table = fail_table
        self.executed = []
        self.batches = []
        self.closed = False

    def execute(self, sql, values):
        self.executed.append((sql, values))

    def fetchone(self):
        return self.existing

    def fetchall(self):
        return [("10001", "SH", "STOCK", "BUY", "0.00008", "5", "0", "0.00001")]

    def executemany(self, sql, values):
        if self.fail_table and ("qmt_trade_records." + self.fail_table) in sql:
            raise RuntimeError("database write failed")
        self.batches.append((sql, values))

    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self, existing=None, fail_table=None):
        self.cursor_value = FakeCursor(existing=existing, fail_table=fail_table)
        self.commits = 0
        self.rollbacks = 0

    def cursor(self):
        return self.cursor_value

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


def _received_run(tmp_path: Path, *, empty: bool = False) -> Path:
    collector = _load_collector()
    result = collector.collect_daily(
        _query({
            "ACCOUNT": [_account()],
            "ORDER": [] if empty else [_order()],
            "DEAL": [] if empty else [_trade()],
        }),
        "10001", "STOCK", str(tmp_path / "source"), str(tmp_path / "state"),
        now=datetime(2026, 9, 4, 15, 30).astimezone(),
    )
    source = Path(result["path"])
    received = (
        tmp_path / "incoming" / "account_id=10001" / "trade_date=20260904"
        / source.name
    )
    shutil.copytree(source, received)
    return received


def test_import_upserts_orders_trades_and_writes_sealed_ack(tmp_path: Path):
    received = _received_run(tmp_path)
    connection = FakeConnection()

    result = importer.import_received_run(
        received,
        connection,
        ack_root=tmp_path / "acks",
        now=datetime(2026, 9, 4, 15, 31).astimezone(),
    )

    assert result["status"] == "IMPORT_SUCCESS" and result["action"] == "IMPORTED"
    assert connection.commits == 1 and connection.rollbacks == 0
    assert len(connection.cursor_value.batches) == 2
    assert all("ON CONFLICT" in sql for sql, _values in connection.cursor_value.batches)
    assert [len(values) for _sql, values in connection.cursor_value.batches] == [1, 1]
    assert any("import_runs" in sql for sql, _values in connection.cursor_value.executed)
    ack = Path(result["ack_path"])
    ack_payload = ack.read_bytes()
    assert json.loads(ack_payload)["manifest_sha256"] == result["manifest_sha256"]
    assert ack.with_suffix(".sha256").read_text().strip() == hashlib.sha256(
        ack_payload
    ).hexdigest()


def test_already_imported_same_manifest_does_not_upsert_again(tmp_path: Path):
    received = _received_run(tmp_path)
    report = importer.validate_received(received)
    connection = FakeConnection(
        existing=(report["manifest_sha256"], "IMPORTED")
    )

    result = importer.import_received_run(received, connection)

    assert result["action"] == "ALREADY_IMPORTED"
    assert connection.cursor_value.batches == []
    assert connection.commits == 1 and connection.rollbacks == 0
    assert not any("fee_rules" in sql for sql, _ in connection.cursor_value.executed)


def test_database_rows_contain_only_recalculated_commission(tmp_path: Path):
    received = _received_run(tmp_path)
    connection = FakeConnection()
    importer.import_received_run(received, connection)
    for sql, values in connection.cursor_value.batches:
        columns = sql.split(" (", 1)[1].split(") VALUES", 1)[0].split(", ")
        row = dict(zip(columns, values[0]))
        assert row["commission"] == 5
        assert row["stamp_tax"] == 0
        assert str(row["transfer_fee"]) == "0.01"
        assert "m_dCommission" not in json.loads(row["raw_json"])
        assert json.loads(row["raw_json"])["m_vendorExtension"] == "kept"


def test_missing_fee_config_rolls_back_without_ack(tmp_path: Path):
    received = _received_run(tmp_path)
    connection = FakeConnection()
    connection.cursor_value.fetchall = lambda: []
    with pytest.raises(ValueError, match="missing enabled fee rule"):
        importer.import_received_run(received, connection, ack_root=tmp_path / "acks")
    assert connection.rollbacks == 1 and connection.commits == 0
    assert connection.cursor_value.batches == []
    assert not (tmp_path / "acks").exists()


def test_different_run_cannot_reprice_existing_account_date(tmp_path: Path):
    received = _received_run(tmp_path)
    connection = FakeConnection()
    answers = iter([None, ("older_run",)])
    connection.cursor_value.fetchone = lambda: next(answers)
    with pytest.raises(ValueError, match="refusing fee recalculation"):
        importer.import_received_run(received, connection)
    assert connection.rollbacks == 1 and connection.cursor_value.batches == []


def test_database_failure_rolls_back_whole_import(tmp_path: Path):
    received = _received_run(tmp_path)
    connection = FakeConnection(fail_table="trades")

    with pytest.raises(RuntimeError, match="database write failed"):
        importer.import_received_run(received, connection)

    assert connection.commits == 0 and connection.rollbacks == 1
    assert connection.cursor_value.closed


def test_empty_success_batch_records_import_without_row_upserts(tmp_path: Path):
    received = _received_run(tmp_path, empty=True)
    connection = FakeConnection()

    result = importer.import_received_run(received, connection)

    assert result["orders"] == 0 and result["trades"] == 0
    assert connection.cursor_value.batches == []
    assert connection.commits == 1


def test_received_account_directory_must_match_manifest(tmp_path: Path):
    received = _received_run(tmp_path)
    wrong = (
        tmp_path / "wrong" / "account_id=99999" / "trade_date=20260904"
        / received.name
    )
    wrong.parent.mkdir(parents=True)
    shutil.copytree(received, wrong)

    with pytest.raises(ValueError, match="account_id directory"):
        importer.validate_received(wrong)


def test_discovery_ignores_partial_directories(tmp_path: Path):
    final = (
        tmp_path / "account_id=10001" / "trade_date=20260904" / "run_final"
    )
    partial = (
        tmp_path / "account_id=10002" / "trade_date=20260904"
        / "run_upload.abc.partial"
    )
    final.mkdir(parents=True)
    partial.mkdir(parents=True)
    (final / "SUCCESS").write_text("\n", encoding="ascii")
    (partial / "SUCCESS").write_text("\n", encoding="ascii")

    assert importer.discover_received(tmp_path) == [final]
