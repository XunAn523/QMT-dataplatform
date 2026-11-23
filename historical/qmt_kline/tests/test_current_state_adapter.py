from collections import Counter
from copy import deepcopy
import json

import pytest

from .test_clickhouse_daily_adapter import build_run, NOW
from .test_delivery_v2 import FakeParquetBackend
from ..contracts.common import read_json
from ..importer.clickhouse_daily_adapter import (
    ClickHouseConfig, FakeClickHouseTransport, RAW_TABLES, RAW_COLUMNS,
    RECONCILE_SIGNATURE_FIELDS, _signature, ReconcileError,
    ClickHouseTransportError,
)
from ..importer.current_state_adapter import (
    CurrentStateDailyAdapter, SCHEMA_MARKER, partition_id,
)
from ..operations.current_state_migration import Migration, winner_select


class CurrentFake(FakeClickHouseTransport):
    def __init__(self):
        super().__init__()
        self.migrated = True
        self.commands = []
        self.replace_count = 0
        self.fail_replace = None
        self.exact_failure = False
        self.definitions = {}

    def rows(self, table, part=None):
        return [dict(r) for r in self.raw_rows if r["__table"] == table and
                (part is None or partition_id(r["period"], r["trade_date"].strftime("%Y%m%d")) == part)]

    def query_rows(self, sql, params):
        self.commands.append(sql)
        if 'qmt:amount-schema' in sql:
            return [{'table':n,'type':'Decimal(38, 16)'} for n in RAW_TABLES.values()]
        if "qmt:current-schema" in sql:
            return [{"name": n, "engine": "MergeTree", "comment": SCHEMA_MARKER if self.migrated else "",
                     "partition_key": "trade_date", "sorting_key": "symbol, adjustment, bar_time",
                     "primary_key": "symbol, adjustment, bar_time"}
                    for n in RAW_TABLES.values()]
        if "qmt:acquisition-watermark" in sql:
            values = [json.loads(r["validation_details"]).get("current_state_reconciliation", {}).get("source_collected_at", "")
                      for rows in self.ledger.values() for r in rows
                      if r["state"] == "PUBLISHED" and r["target_date"].isoformat() == params["target"]]
            return [{"latest": max(values, default="")}]
        if sql.startswith("CREATE TABLE "):
            name, source = sql.split()[2], sql.split()[4]
            assert name not in self.definitions
            self.definitions[name] = source
            return []
        if "qmt:partition-stats" in sql:
            rows = self.rows(sql.split(" FROM ")[1].split()[0], params["part"])
            return [{"rows": len(rows), "keys": len({self.key(r) for r in rows})}]
        if " ATTACH PARTITION " in sql:
            table, source, part = sql.split()[2], sql.split()[-1], sql.split("'")[1]
            self.raw_rows.extend({**r, "__table": table} for r in self.rows(source, part))
            return []
        if "qmt:merge-current" in sql:
            candidate = sql.split("INSERT INTO ")[1].split()[0]
            sources = sql.split(" FROM ")
            live, delta = sources[1].split()[0], sources[-1].split()[0]
            changes = self.rows(delta)
            keys = {self.key(r) for r in changes}
            rows = [r for r in self.rows(live, params["part"]) if self.key(r) not in keys] + changes
            self.raw_rows.extend({**r, "__table": candidate} for r in rows)
            return []
        if "qmt:partition-exact" in sql:
            return [{"differences": 1 if self.exact_failure else 0}]
        if " REPLACE PARTITION " in sql:
            table, source, part = sql.split()[2], sql.split()[-1], sql.split("'")[1]
            old = self.rows(table, part)
            self.raw_rows = [r for r in self.raw_rows if r not in old]
            self.raw_rows.extend({**r, "__table": table} for r in self.rows(source, part))
            self.replace_count += 1
            if self.replace_count == self.fail_replace:
                raise RuntimeError("lost replace response")
            return []
        return super().query_rows(sql, params)

    @staticmethod
    def key(row):
        return row["symbol"], row["adjustment"], str(row["bar_time"])

    def insert_rows(self, table, columns, rows, *, settings):
        if table in self.definitions:
            start = len(self.raw_rows)
            super().insert_rows(self.definitions[table], columns, rows, settings=settings)
            for row in self.raw_rows[start:]:
                row["__table"] = table
        else:
            super().insert_rows(table, columns, rows, settings=settings)

    def current_signature_diff(self, tables, target_date, path):
        expected = [json.loads(line) for line in path.read_text().splitlines()]
        actual = [r for r in self.raw_rows if r["__table"] in tables and
                  str(r["trade_date"]) == target_date]
        if self.reconcile_mutator:
            actual = self.reconcile_mutator(actual)
        e = Counter(_signature(r, RECONCILE_SIGNATURE_FIELDS) for r in expected)
        a = Counter(_signature(r, RECONCILE_SIGNATURE_FIELDS) for r in actual)
        return {"expected_only": sum((e-a).values()), "actual_only": sum((a-e).values())}


def service(tmp_path):
    fake = CurrentFake()
    adapter = CurrentStateDailyAdapter(
        ClickHouseConfig(single_writer_lock_path=tmp_path / "writer.lock", insert_batch_rows=2),
        fake, backend=FakeParquetBackend(), clock=lambda: NOW)
    return adapter, fake


def live_rows(fake):
    return [r for r in fake.raw_rows if r["__table"].split(".")[1] in RAW_TABLES.values()]


def test_daily_preflight_counts_only_the_delivery_day(tmp_path):
    adapter, fake = service(tmp_path)
    queries = []
    original = fake.query_rows

    def capture(sql, params):
        if 'qmt:run-count' in sql:
            queries.append((sql, params))
        return original(sql, params)

    fake.query_rows = capture
    delivery = build_run(tmp_path, 'daily-count-scope')
    adapter.safety_preflight(delivery)

    assert len(queries) == len(RAW_TABLES)
    assert all('trade_date = {target_date:Date}' in sql
               and 'run_id = {run_id:String}' in sql
               and params['target_date'] == '2026-08-28'
               for sql, params in queries)


def test_identical_cross_run_skips_all_rows_and_ack_audit_passes(tmp_path):
    a, fake = service(tmp_path)
    first, second = build_run(tmp_path, "first"), build_run(tmp_path, "second")
    a.execute(first)
    before = deepcopy(live_rows(fake))
    replacements = fake.replace_count
    result = a.execute(second)
    assert live_rows(fake) == before
    assert fake.replace_count == replacements
    assert len(before) == 36
    assert result.reconciliation["row_count"] == 36
    assert result.ack_eligible
    assert a.lightweight_audit(second, result.reconciliation)["ack_eligible"]
    assert a.audit(second)["status"] == "PASS"


def test_new_day_attaches_delta_parts_without_rewriting_them(tmp_path):
    a, fake = service(tmp_path)
    result = a.execute(build_run(tmp_path, "first"))
    assert result.ack_eligible
    assert len(live_rows(fake)) == 36
    assert not any("qmt:merge-current" in sql for sql in fake.commands)
    assert sum(" ATTACH PARTITION " in sql and "_candidate_" in sql
               for sql in fake.commands) == len(RAW_TABLES)
    assert sum("qmt:partition-exact" in sql for sql in fake.commands) >= len(RAW_TABLES)


def test_existing_day_still_merges_changed_rows(tmp_path):
    a, fake = service(tmp_path)
    a.execute(build_run(tmp_path, "first"))
    fake.commands.clear()
    def change(frames):
        frames[("1m", "none")].loc[0, "close"] = 9.99
    a.execute(build_run(tmp_path, "second", mutate=change))
    assert any("qmt:merge-current" in sql for sql in fake.commands)


def test_changed_bar_overwrites_and_content_revert_advances_revision(tmp_path):
    a, fake = service(tmp_path)
    a.execute(build_run(tmp_path, "first"))
    def change(frames):
        frames[("1m", "none")].loc[0, "close"] = 9.99
    result = a.execute(build_run(tmp_path, "second", mutate=change))
    assert len(live_rows(fake)) == 36
    assert sum(r["revision"] == 2 for r in live_rows(fake)) == 1
    assert result.ack_eligible
    a.execute(build_run(tmp_path, "third"))
    assert len(live_rows(fake)) == 36
    assert sum(r["revision"] == 3 for r in live_rows(fake)) == 1


def test_unmigrated_database_refuses_writes(tmp_path):
    a, fake = service(tmp_path)
    fake.migrated = False
    with pytest.raises(ReconcileError, match="migration"):
        a.execute(build_run(tmp_path, "first"))
    assert not fake.insert_calls


def test_candidate_failure_leaves_live_untouched(tmp_path):
    a, fake = service(tmp_path)
    fake.exact_failure = True
    with pytest.raises(ReconcileError, match="exact"):
        a.execute(build_run(tmp_path, "first"))
    assert not live_rows(fake)
    assert fake.replace_count == 0
    assert fake.ledger_rows("first")[-1]["state"] == "FAILED"


def test_lost_candidate_response_retries_same_failed_run_without_live_duplicates(tmp_path):
    a, fake = service(tmp_path)
    delivery = build_run(tmp_path, "first")
    original = fake.query_rows
    lost = False

    def lose_response_after_attach(sql, params):
        nonlocal lost
        rows = original(sql, params)
        if not lost and " ATTACH PARTITION " in sql and "_candidate_" in sql:
            lost = True
            raise ClickHouseTransportError("lost candidate response")
        return rows

    fake.query_rows = lose_response_after_attach
    with pytest.raises(ClickHouseTransportError, match="lost candidate response"):
        a.execute(delivery)
    assert not live_rows(fake)
    assert not a.journal_path.exists()
    assert fake.ledger_rows("first")[-1]["state"] == "FAILED"

    result = a.execute(delivery)
    assert result.ack_eligible
    assert len(live_rows(fake)) == 36
    assert [r["state"] for r in fake.ledger_rows("first")][-1] == "PUBLISHED"


def test_lost_replace_response_retains_journal_and_resumes_without_duplicates(tmp_path):
    a, fake = service(tmp_path)
    delivery = build_run(tmp_path, "first")
    fake.fail_replace = 2
    with pytest.raises(RuntimeError, match="lost replace"):
        a.execute(delivery)
    assert a.journal_path.exists()
    assert fake.ledger_rows("first")[-1]["state"] == "FAILED"
    with pytest.raises(Exception, match="another publication"):
        a.execute(build_run(tmp_path, "other"))
    fake.fail_replace = None
    result = a.execute(delivery)
    assert result.ack_eligible
    assert len(live_rows(fake)) == 36
    assert not a.journal_path.exists()
    assert list(tmp_path.glob("*.done.*"))
    assert a.lightweight_audit(delivery, result.reconciliation)["ack_eligible"]


def test_identical_newer_run_advances_watermark_without_rewriting_rows(tmp_path):
    a, fake = service(tmp_path)
    a.execute(build_run(tmp_path, "first"))
    before = deepcopy(live_rows(fake))
    a.execute(build_run(tmp_path, "newer", manifest_mutate=lambda m: m.update(
        collection_completed_at="2026-08-28T18:32:12.345")))
    assert live_rows(fake) == before
    with pytest.raises(Exception, match="watermark"):
        a.execute(build_run(tmp_path, "late", manifest_mutate=lambda m: m.update(
            collection_completed_at="2026-08-28T17:32:12.345")))


def test_duplicate_current_key_fails_closed(tmp_path):
    a, fake = service(tmp_path)
    a.execute(build_run(tmp_path, "first"))
    fake.raw_rows.append(dict(live_rows(fake)[0]))
    with pytest.raises(ReconcileError, match="duplicate"):
        a.execute(build_run(tmp_path, "second"))


def test_raw_read_batches_large_daily_symbol_list(tmp_path):
    a, fake = service(tmp_path)
    symbols = [f"{number:06d}.SH" for number in range(5_545)]
    a._read_raw("1d", __import__("datetime").date(2026, 8, 31), "none", symbols)
    calls = [sql for sql in fake.commands if "qmt:raw-read" in sql]
    assert len(calls) == 12
    # The fake records the SQL calls; the transport counter confirms each was a request.
    assert fake.query_count == 12


@pytest.mark.parametrize("period,expected", [("1m", "20260904"), ("1d", "20260904")])
def test_partition_boundaries(period, expected):
    assert partition_id(period, "20260904") == expected


def test_migration_winner_uses_latest_published_whole_row():
    sql = winner_select("qmt_history_dev.qmt_kline_1m_raw", "qmt_history_dev")
    assert "argMax(state, state_version)='PUBLISHED'" in sql
    assert "ORDER BY collected_at DESC, ingested_at DESC, run_id DESC" in sql
    assert "LIMIT 1 BY symbol, adjustment, bar_time" in sql
    assert sql.startswith("SELECT " + ", ".join(RAW_COLUMNS))


def test_migration_inspect_reports_space_and_requires_atomic_database(tmp_path):
    class InspectMigration(Migration):
        def query(self, sql, params=None):
            if "system.databases" in sql:
                return [{"engine": "Atomic"}]
            if "system.tables" in sql:
                return [{"name": params["name"], "uuid": params["name"],
                         "engine": "MergeTree", "comment": ""}]
            if "system.parts" in sql:
                return [{"bytes_on_disk": 100}]
            if "system.disks" in sql:
                return [{"name": "cold_hdd", "free_space": 1_000,
                         "total_space": 10_000}]
            if "AS conflicts" in sql:
                return [{"conflicts": 0}]
            if "unpublished_rows" in sql:
                return [{"rows": 20, "keys": 10, "unpublished_rows": 0}]
            raise AssertionError(sql)

    migration = InspectMigration(
        type("Config", (), {"database": "qmt_history_dev"})(), None,
        tmp_path / "state.json",
    )
    report = migration.inspect()
    assert report["database_engine"] == "Atomic"
    assert report["active_bytes_total"] == 600
    assert report["required_free_bytes"] == 900
    assert report["space_status"] == "PASS"
    assert len(report["tables"]) == 6


def test_migration_prepare_refuses_insufficient_space_before_writes(tmp_path):
    class NoSpaceMigration(Migration):
        def inspect(self):
            return {"space_status": "INSUFFICIENT", "tables": []}

    migration = NoSpaceMigration(
        type("Config", (), {"database": "qmt_history_dev"})(), None,
        tmp_path / "state.json",
    )
    with pytest.raises(ValueError, match="free space"):
        migration.prepare()
    assert not migration.state_file.exists()


def test_migration_cleanup_drops_only_recorded_old_tables_and_is_resumable(tmp_path):
    class CleanupMigration(Migration):
        def __init__(self, state_file):
            super().__init__(type("Config", (), {"database": "qmt_history_dev"})(),
                             None, state_file)
            self.tables = {}
            self.counts = {}
            self.drops = []

        def query(self, sql, params=None):
            if "FROM system.tables" in sql:
                value = self.tables.get(params["name"])
                return [dict(value)] if value else []
            if sql.startswith("SELECT count() AS rows, uniqExact"):
                name = sql.split(" FROM qmt_history_dev.", 1)[1].split()[0]
                return [{"rows": self.counts[name], "keys": self.counts[name]}]
            if sql.startswith("SELECT count() AS rows FROM qmt_history_dev."):
                name = sql.split(" FROM qmt_history_dev.", 1)[1].split()[0]
                return [{"rows": self.counts[name]}]
            if sql.startswith("DROP TABLE qmt_history_dev."):
                name = sql.split("DROP TABLE qmt_history_dev.", 1)[1].split()[0]
                self.drops.append(name)
                self.tables.pop(name)
                return []
            raise AssertionError(sql)

    migration = CleanupMigration(tmp_path / "state.json")
    payload = {"database": "qmt_history_dev", "token": "a" * 32,
               "phase": "APPLIED", "tables": []}
    for index, name in enumerate(RAW_TABLES.values()):
        candidate = name + "_unique_" + "a" * 32
        item = {"name": name, "candidate": candidate,
                "old_uuid": "old-" + str(index), "new_uuid": "new-" + str(index),
                "old_rows": index + 10, "keys": index + 5}
        payload["tables"].append(item)
        migration.tables[name] = {"name": name, "uuid": item["new_uuid"],
                                  "engine": "MergeTree", "comment": SCHEMA_MARKER}
        migration.tables[candidate] = {"name": candidate, "uuid": item["old_uuid"],
                                       "engine": "MergeTree", "comment": ""}
        migration.counts[name] = item["keys"]
        migration.counts[candidate] = item["old_rows"]
    migration.save(payload)

    first_backup = payload["tables"][0]["candidate"]
    migration.tables[first_backup]["uuid"] = "unexpected"
    with pytest.raises(ValueError, match="backup table identity changed"):
        migration.cleanup()
    assert migration.drops == []
    migration.tables[first_backup]["uuid"] = payload["tables"][0]["old_uuid"]

    result = migration.cleanup()
    assert result["phase"] == "CLEANED"
    assert migration.drops == [item["candidate"] for item in payload["tables"]]
    assert result["dropped_tables"] == migration.drops
    assert migration.cleanup()["phase"] == "CLEANED"
