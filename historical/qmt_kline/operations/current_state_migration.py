"""Offline-reviewed, operator-run migration. Default action is read-only inspection.

The six exchanges and explicitly approved old-table cleanup are resumable.
Keep producers and the writer timer paused throughout apply/rollback/cleanup.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import uuid
from pathlib import Path

from ..contracts.common import atomic_json, read_json
from ..contracts.daily_ack import canonical_sha256
from ..importer.clickhouse_daily_adapter import RAW_COLUMNS, RAW_TABLES, SingleWriterGuard, HttpxClickHouseTransport
from ..importer.current_state_adapter import KEY_SQL, SCHEMA_MARKER, CurrentStateDailyAdapter
from ..importer.daily_clickhouse_import_cli import config_from_environment

CONFIRMATION = "KLINE_CURRENT_STATE_MIGRATION_APPROVED"
CLEANUP_CONFIRMATION = "KLINE_OLD_TABLES_DELETE_APPROVED"


def published_runs(database):
    return ("SELECT run_id FROM " + database + ".qmt_ingest_runs GROUP BY run_id "
            "HAVING argMax(state, state_version)='PUBLISHED'")


def winner_select(source, database):
    # Whole rows, not independent argMax per column. revision is NOT freshness.
    return ("SELECT " + ", ".join(RAW_COLUMNS) + " FROM " + source +
            " WHERE run_id IN (" + published_runs(database) + ") "
            "ORDER BY collected_at DESC, ingested_at DESC, run_id DESC "
            "LIMIT 1 BY " + KEY_SQL)


class Migration:
    def __init__(self, config, transport, state_file):
        self.config, self.transport = config, transport
        self.state_file = Path(state_file)
        self.database = config.database

    def query(self, sql, params=None):
        return self.transport.query_rows(sql, params or {})

    def table_info(self, name):
        rows = self.table_info_optional(name)
        if len(rows) != 1:
            raise ValueError("missing or ambiguous table: " + name)
        return rows[0]

    def table_info_optional(self, name):
        rows = self.query(
            "SELECT name, uuid, engine, comment FROM system.tables WHERE database={db:String} "
            "AND name={name:String} FORMAT JSONEachRow", {"db": self.database, "name": name})
        if len(rows) > 1:
            raise ValueError("ambiguous table: " + name)
        return rows

    def inspect(self):
        engine = self.query("SELECT engine FROM system.databases WHERE name={db:String} FORMAT JSONEachRow",
                            {"db": self.database})
        if not engine or engine[0]["engine"] != "Atomic":
            raise ValueError("migration requires an Atomic database")
        result = []
        for name in RAW_TABLES.values():
            info = self.table_info(name)
            if info["engine"] != "MergeTree":
                raise ValueError("only existing MergeTree tables are supported")
            table = self.database + "." + name
            counts = self.query(
                "SELECT count() AS rows, uniqExact(tuple(" + KEY_SQL + ")) AS keys, "
                "countIf(run_id NOT IN (" + published_runs(self.database) + ")) AS unpublished_rows "
                "FROM " + table + " FORMAT JSONEachRow")[0]
            # Ambiguous acquisition ties require operator review, not arbitrary overwrite.
            conflicts = self.query(
                "SELECT count() AS conflicts FROM (SELECT " + KEY_SQL + ", collected_at FROM " + table +
                " WHERE run_id IN (" + published_runs(self.database) + ") GROUP BY " + KEY_SQL +
                ", collected_at HAVING uniqExact(source_row_hash)>1) FORMAT JSONEachRow")[0]
            size = self.query(
                "SELECT coalesce(sum(bytes_on_disk), 0) AS bytes_on_disk FROM system.parts "
                "WHERE active AND database={db:String} AND table={name:String} FORMAT JSONEachRow",
                {"db": self.database, "name": name},
            )[0]
            result.append({**info, **counts, **conflicts, **size})
        disk = self.query(
            "SELECT name, free_space, total_space FROM system.disks "
            "WHERE name='cold_hdd' FORMAT JSONEachRow"
        )
        if len(disk) != 1:
            raise ValueError("cold_hdd disk is missing or ambiguous")
        active_bytes = sum(int(row["bytes_on_disk"]) for row in result)
        required_free = math.ceil(active_bytes * 1.5)
        return {
            "database_engine": engine[0]["engine"],
            "tables": result,
            "active_bytes_total": active_bytes,
            "required_free_bytes": required_free,
            "cold_hdd": disk[0],
            "space_status": (
                "PASS" if int(disk[0]["free_space"]) >= required_free else "INSUFFICIENT"
            ),
        }

    def save(self, payload):
        atomic_json(self.state_file, {"payload": payload, "sha256": canonical_sha256(payload)})
        if os.name == "posix":
            fd = os.open(self.state_file.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)

    def load(self):
        value = read_json(self.state_file)
        payload = value["payload"]
        if value["sha256"] != canonical_sha256(payload) or payload["database"] != self.database:
            raise ValueError("migration evidence identity/checksum mismatch")
        token = payload["token"]
        if len(token) != 32 or any(c not in "0123456789abcdef" for c in token):
            raise ValueError("invalid migration token")
        if [t["name"] for t in payload["tables"]] != list(RAW_TABLES.values()):
            raise ValueError("migration table inventory mismatch")
        for item in payload["tables"]:
            if item["candidate"] != item["name"] + "_unique_" + token:
                raise ValueError("invalid migration candidate")
        return payload

    def exact(self, actual, desired):
        fields = ", ".join(RAW_COLUMNS)
        row = self.query(
            "WITH wanted AS (" + desired + "), actual AS (SELECT " + fields + " FROM " + actual + ") "
            "SELECT (SELECT count() FROM (SELECT * FROM wanted EXCEPT ALL SELECT * FROM actual)) "
            "+ (SELECT count() FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM wanted)) "
            "AS differences FORMAT JSONEachRow")[0]
        if int(row["differences"]):
            raise ValueError("migration exact row comparison failed")

    def prepare(self):
        if self.state_file.exists():
            raise ValueError("state file already exists; inspect it, do not overwrite")
        report = self.inspect()
        if report["space_status"] != "PASS":
            raise ValueError("cold_hdd free space is below the reviewed migration reserve")
        if any(int(r["unpublished_rows"]) or int(r["conflicts"])
               for r in report["tables"]):
            raise ValueError("unpublished rows or conflicting acquisition ties require review")
        if any(r["comment"] == SCHEMA_MARKER for r in report["tables"]):
            raise ValueError("already or partially migrated; use the original migration state")
        token = uuid.uuid4().hex
        payload = {"database": self.database, "token": token, "phase": "BUILDING", "tables": []}
        for info in report["tables"]:
            name = info["name"]
            payload["tables"].append({"name": name, "candidate": name + "_unique_" + token,
                "old_uuid": str(info["uuid"]), "old_rows": int(info["rows"]), "keys": int(info["keys"])})
        self.save(payload)
        for item in payload["tables"]:
            live = self.database + "." + item["name"]
            candidate = self.database + "." + item["candidate"]
            self.query(
                "CREATE TABLE " + candidate + " AS " + live +
                " ENGINE = MergeTree PARTITION BY trade_date "
                "PRIMARY KEY (" + KEY_SQL + ") ORDER BY (" + KEY_SQL + ") "
                "SETTINGS disk='cold_hdd'"
            )
            self.query("INSERT INTO " + candidate + " (" + ", ".join(RAW_COLUMNS) + ") " +
                       winner_select(live, self.database) +
                       " SETTINGS async_insert=0, wait_for_async_insert=1")
            self.exact(candidate, winner_select(live, self.database))
            counts = self.query("SELECT count() AS rows, uniqExact(tuple(" + KEY_SQL + ")) AS keys FROM " +
                                candidate + " FORMAT JSONEachRow")[0]
            if int(counts["rows"]) != item["keys"] or int(counts["keys"]) != item["keys"]:
                raise ValueError("migration key coverage mismatch")
            self.query("ALTER TABLE " + candidate + " MODIFY COMMENT '" + SCHEMA_MARKER + "'")
            item["new_uuid"] = str(self.table_info(item["candidate"])["uuid"])
            self.save(payload)
        payload["phase"] = "PREPARED"
        self.save(payload)
        return payload

    def apply(self, rollback=False):
        payload = self.load()
        allowed = {"PREPARED", "APPLYING", "APPLIED"} if not rollback else {"APPLYING", "APPLIED", "ROLLING_BACK", "ROLLED_BACK"}
        if payload["phase"] not in allowed:
            raise ValueError("migration phase does not permit this operation")
        # Verify all six identities/content BEFORE starting or resuming exchanges.
        for item in payload["tables"]:
            live_info = self.table_info(item["name"])
            candidate_info = self.table_info(item["candidate"])
            pair = {str(live_info["uuid"]), str(candidate_info["uuid"])}
            if pair != {item["old_uuid"], item["new_uuid"]}:
                raise ValueError("table UUID changed; refuse migration")
            old_name = item["name"] if str(live_info["uuid"]) == item["old_uuid"] else item["candidate"]
            new_name = item["candidate"] if old_name == item["name"] else item["name"]
            old = self.database + "." + old_name
            new = self.database + "." + new_name
            count = self.query("SELECT count() AS rows FROM " + old + " FORMAT JSONEachRow")[0]
            if int(count["rows"]) != item["old_rows"]:
                raise ValueError("source rows changed after prepare")
            self.exact(new, winner_select(old, self.database))
        payload["phase"] = "ROLLING_BACK" if rollback else "APPLYING"
        self.save(payload)
        for item in payload["tables"]:
            wanted = item["old_uuid"] if rollback else item["new_uuid"]
            if str(self.table_info(item["name"])["uuid"]) != wanted:
                self.query("EXCHANGE TABLES " + self.database + "." + item["name"] +
                           " AND " + self.database + "." + item["candidate"])
                if str(self.table_info(item["name"])["uuid"]) != wanted:
                    raise ValueError("exchange readback failed")
        payload["phase"] = "ROLLED_BACK" if rollback else "APPLIED"
        self.save(payload)
        return payload

    def cleanup(self):
        payload = self.load()
        if payload["phase"] == "CLEANED":
            return payload
        if payload["phase"] not in {"APPLIED", "CLEANING"}:
            raise ValueError("migration phase does not permit old-table cleanup")

        # Validate every live table and every backup that still exists before DROP.
        for item in payload["tables"]:
            live = self.table_info(item["name"])
            if (str(live["uuid"]) != item["new_uuid"] or
                    live["engine"] != "MergeTree" or
                    live["comment"] != SCHEMA_MARKER):
                raise ValueError("live table identity/schema changed; refuse cleanup")
            counts = self.query(
                "SELECT count() AS rows, uniqExact(tuple(" + KEY_SQL + ")) AS keys FROM " +
                self.database + "." + item["name"] + " FORMAT JSONEachRow"
            )[0]
            if int(counts["rows"]) != int(counts["keys"]):
                raise ValueError("live table contains duplicate business keys")
            backup = self.table_info_optional(item["candidate"])
            if not backup:
                if payload["phase"] != "CLEANING":
                    raise ValueError("backup table is missing before cleanup")
                continue
            if str(backup[0]["uuid"]) != item["old_uuid"]:
                raise ValueError("backup table identity changed; refuse cleanup")
            count = self.query(
                "SELECT count() AS rows FROM " + self.database + "." +
                item["candidate"] + " FORMAT JSONEachRow"
            )[0]
            if int(count["rows"]) != item["old_rows"]:
                raise ValueError("backup table rows changed; refuse cleanup")

        payload.setdefault("dropped_tables", [])
        payload["phase"] = "CLEANING"
        self.save(payload)
        for item in payload["tables"]:
            if self.table_info_optional(item["candidate"]):
                self.query("DROP TABLE " + self.database + "." + item["candidate"] + " SYNC")
                if self.table_info_optional(item["candidate"]):
                    raise ValueError("backup table still exists after DROP")
            if item["candidate"] not in payload["dropped_tables"]:
                payload["dropped_tables"].append(item["candidate"])
                self.save(payload)
        payload["phase"] = "CLEANED"
        self.save(payload)
        return payload


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--action", choices=("inspect", "prepare", "apply", "rollback", "cleanup", "resume"), default="inspect")
    parser.add_argument("--state-file", type=Path)
    parser.add_argument("--delivery", type=Path)
    parser.add_argument("--confirm")
    args = parser.parse_args(argv)
    required_confirmation = (CLEANUP_CONFIRMATION if args.action == "cleanup"
                             else CONFIRMATION)
    if args.action != "inspect" and args.confirm != required_confirmation:
        parser.error("writes require --confirm " + required_confirmation)
    if args.action in {"prepare", "apply", "rollback", "cleanup"} and args.state_file is None:
        parser.error("--state-file is required")
    if args.action == "resume" and args.delivery is None:
        parser.error("resume requires the original --delivery")
    config = config_from_environment(os.environ)
    from dataclasses import replace
    config = replace(config, read_timeout=600)
    transport = HttpxClickHouseTransport(config)
    try:
        if args.action == "resume":
            adapter = CurrentStateDailyAdapter(config, transport)
            if not adapter.journal_path.exists():
                raise ValueError("no pending publication; resume must not start a new import")
            result = adapter.execute(args.delivery)
            print(json.dumps({"state": result.state, "run_id": result.run_id,
                              "ack_eligible": result.ack_eligible}))
            return
        with SingleWriterGuard(config.single_writer_lock_path):
            if config.single_writer_lock_path.with_suffix(".current-publication.json").exists():
                raise ValueError("pending daily publication; resolve it before schema migration")
            migration = Migration(config, transport, args.state_file or Path("unused-read-only"))
            if args.action == "inspect":
                result = migration.inspect()
            elif args.action == "prepare":
                result = migration.prepare()
            elif args.action == "cleanup":
                result = migration.cleanup()
            else:
                result = migration.apply(rollback=args.action == "rollback")
            print(json.dumps(result, ensure_ascii=False, default=str, indent=2))
    finally:
        transport.close()


if __name__ == "__main__":
    main()
