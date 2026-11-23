"""Unique current bars, staged partition publication, and durable resume evidence.

The legacy adapter remains available only for historical compatibility tests.
Production entry points use this adapter and refuse an unmigrated schema.
"""
from __future__ import annotations

import json
import os
import uuid
from collections import Counter
from datetime import datetime, timezone

from .clickhouse_daily_adapter import (
    AdapterResult, ClickHouseDailyAdapter, RAW_COLUMNS, RAW_TABLES,
    RAW_READ_SYMBOL_BATCH_SIZE, RECONCILE_SIGNATURE_FIELDS,
    ReconcileError, RunIdentityConflict,
    SingleWriterBusy,
    _parse_bar_time, _parse_datetime,
)
from ..contracts.common import PERIODS, atomic_json, read_json
from ..contracts.daily_ack import canonical_sha256
from ..contracts.daily_import_contract import (
    PhysicalRowAction, RevisionDecision, RevisionReason, VersionAction,
    validate_publish_gate,
)

SCHEMA_MARKER = "qmt_current_state_v1"
KEY_SQL = "symbol, adjustment, bar_time"


def utc_time(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def key_expression(value):
    return "".join(str(value).replace("`", "").split()).strip("()")


def partition_id(period, trade_date):
    day = datetime.strptime(str(trade_date), "%Y%m%d")
    if period not in PERIODS:
        raise ValueError("unsupported period")
    return day.strftime("%Y%m%d")


def current_row(draft, matching):
    """Compare only current content. A -> B -> A receives revision 3, not 1."""
    if len(matching) > 1:
        raise ReconcileError("duplicate current business key; migration or repair required")
    final = dict(draft)
    if not matching:
        return RevisionDecision(1, VersionAction.NEW_REVISION,
                                PhysicalRowAction.INSERT, RevisionReason.FIRST_VERSION), final
    old = matching[0]
    revision = int(old["revision"])
    if old["source_row_hash"] == draft["source_row_hash"]:
        # Do not invent current-run lineage for a skipped row.
        final.update({field: old[field] for field in RECONCILE_SIGNATURE_FIELDS})
        return RevisionDecision(revision, VersionAction.REUSE_REVISION,
                                PhysicalRowAction.SKIP, RevisionReason.CURRENT_RUN_ROW_EXISTS), final
    if utc_time(old["collected_at"]) > utc_time(draft["collected_at"]):
        raise RunIdentityConflict("older acquisition cannot overwrite newer current content")
    if revision >= 2**64 - 1:
        raise ReconcileError("revision overflow")
    final["revision"] = revision + 1
    return RevisionDecision(revision + 1, VersionAction.NEW_REVISION,
                            PhysicalRowAction.INSERT, RevisionReason.NEW_CONTENT), final


class CurrentStateDailyAdapter(ClickHouseDailyAdapter):
    @property
    def journal_path(self):
        return self.config.single_writer_lock_path.with_suffix(".current-publication.json")

    def _schema_gate(self):
        amount_columns = self.transport.query_rows(
            "/* qmt:amount-schema */ SELECT table, type FROM system.columns "
            "WHERE database={database:String} AND table IN {names:Array(String)} "
            "AND name='amount' FORMAT JSONEachRow",
            {'database':self.config.database, 'names':list(RAW_TABLES.values())})
        if (len(amount_columns) != 6 or {r['table'] for r in amount_columns} != set(RAW_TABLES.values())
                or any(r['type'] != 'Decimal(38, 16)' for r in amount_columns)):
            raise ReconcileError('amount Decimal(38,16) migration required; writes refused')
        rows = self.transport.query_rows(
            "/* qmt:current-schema */ SELECT name, engine, comment, partition_key, "
            "sorting_key, primary_key FROM system.tables "
            "WHERE database={database:String} AND name IN {names:Array(String)} "
            "FORMAT JSONEachRow",
            {"database": self.config.database, "names": list(RAW_TABLES.values())},
        )
        if (len(rows) != 6 or {r["name"] for r in rows} != set(RAW_TABLES.values())
                or any(r["engine"] != "MergeTree" or r["comment"] != SCHEMA_MARKER
                       or key_expression(r["partition_key"]) != "trade_date"
                       or key_expression(r["sorting_key"])
                       != "symbol,adjustment,bar_time"
                       or key_expression(r["primary_key"])
                       != "symbol,adjustment,bar_time"
                       for r in rows)):
            raise ReconcileError("current-state schema migration is not complete; writes refused")

    def _preflight_loaded(self, delivery_dir, validation, manifest, universe, *, plan_routes):
        self._schema_gate()
        if self.journal_path.exists():
            try:
                journal = read_json(self.journal_path)
            except FileNotFoundError:
                # The other writer may finish between exists() and open().
                return super()._preflight_loaded(
                    delivery_dir, validation, manifest, universe, plan_routes=plan_routes)
            payload = journal.get("payload", {})
            if (journal.get('sha256') == canonical_sha256(payload)
                    and payload.get('manifest', {}).get('task_kind') == 'BACKFILL'
                    and manifest.get('task_kind') != 'BACKFILL'):
                raise SingleWriterBusy('backfill publication requires completion before DAILY')
            if (journal.get("sha256") != canonical_sha256(payload)
                    or payload.get("manifest", {}).get("run_id") != manifest["run_id"]
                    or payload.get("validation", {}).get("manifest_sha256")
                    != validation["manifest_sha256"]):
                raise ReconcileError(
                    "another partition publication is pending; operator review required"
                )
            history = self._ledger_rows(manifest["run_id"])
            self._validate_identity(history, manifest, validation)
            return {
                "run_classification": "FAILED_RETRY",
                "ledger_latest_state": history[-1]["state"] if history else None,
                "current_state_version": int(history[-1]["state_version"]) if history else 0,
                "universe_action": self._universe_action(universe),
                "current_run_raw_rows": {},
                "planning_mode": "SAFETY_ONLY",
                "coverage": {
                    name: validation["coverage"][name] for name in (
                        "nonempty_symbol_count", "empty_symbol_count",
                        "missing_symbol_count",
                    )
                },
                "publication_resume_required": True,
            }
        return super()._preflight_loaded(
            delivery_dir, validation, manifest, universe, plan_routes=plan_routes)

    def audit(self, delivery_dir):
        self._schema_gate()
        return super().audit(delivery_dir)

    def lightweight_audit(
        self, delivery_dir, reconciliation, *, validated_delivery=None,
    ):
        self._schema_gate()
        return super().lightweight_audit(
            delivery_dir, reconciliation,
            validated_delivery=validated_delivery,
        )

    def _resume_publication(self, manifest, validation):
        self._schema_gate()
        if not self.journal_path.exists():
            return None
        journal = read_json(self.journal_path)
        payload = journal["payload"]
        if canonical_sha256(payload) != journal["sha256"]:
            raise ReconcileError("publication journal checksum mismatch")
        if (payload["manifest"]["run_id"] != manifest["run_id"]
                or payload["validation"]["manifest_sha256"] != validation["manifest_sha256"]):
            raise RunIdentityConflict("another publication is pending; refusing a different run")
        # Immutable prepared partitions may be applied repeatedly after a lost response.
        self._publication = payload
        evidence = self._publish_evidence(
            manifest, payload["validation"], payload["reconciliation"])
        validate_publish_gate(evidence, evidence)
        history = self._ledger_rows(manifest["run_id"])
        state = history[-1]["state"] if history else None
        if state == "PUBLISHED":
            self._finish_raw_write()
            return AdapterResult(manifest["run_id"], "PUBLISHED", True,
                                 payload["reconciliation"])
        if state not in {"FAILED", "LOADING", "LOADED"}:
            raise RunIdentityConflict("pending publication has unexpected ledger state")
        v = payload["validation"]
        reconciliation = payload["reconciliation"]
        if state == "FAILED":
            for next_state in ("RECEIVED", "VALIDATED", "LOADING"):
                self._append_state(manifest, v, next_state,
                                   coverage=None if next_state == "RECEIVED" else v["coverage"])
            state = "LOADING"
        if state == "LOADING":
            self._append_state(manifest, v, "LOADED", reconciliation=reconciliation,
                               coverage=v["coverage"])
        self._apply_partitions(payload)
        self._append_state(manifest, v, "PUBLISHED", reconciliation=reconciliation,
                           coverage=v["coverage"])
        self._finish_raw_write()
        return AdapterResult(manifest["run_id"], "PUBLISHED", True, reconciliation)

    def _begin_raw_write(self, manifest, validation):
        self._check_acquisition_watermark(manifest)
        self._token = uuid.uuid4().hex
        self._target = manifest["target_trade_date"]
        self._deltas = {}
        self._candidates = {}
        self._publication = None
        self._changed = Counter()

    def _check_acquisition_watermark(self, manifest):
        watermark = self.transport.query_rows(
            "/* qmt:acquisition-watermark */ SELECT max(JSONExtractString(validation_details, "
            "'current_state_reconciliation', 'source_collected_at')) AS latest "
            "FROM " + self._table("qmt_ingest_runs") +
            " WHERE state='PUBLISHED' AND target_date={target:Date} FORMAT JSONEachRow",
            {"target": datetime.strptime(manifest["target_trade_date"], "%Y%m%d").date().isoformat()},
        )[0]["latest"]
        if watermark and utc_time(watermark) > _parse_datetime(manifest["collection_completed_at"]).astimezone(timezone.utc):
            raise RunIdentityConflict("older acquisition than published date watermark")

    def _decide_raw_row(self, draft, matching, manifest):
        return current_row(draft, matching)

    def _audit_success_history(self, history):
        # The complete state machine was validated by the base implementation.
        return history[-5:]

    def _read_raw(self, period, target, adjustment, symbols):
        sql = (
            "/* qmt:raw-read */ SELECT " +
            ", ".join(dict.fromkeys((*RECONCILE_SIGNATURE_FIELDS, "collected_at"))) +
            " FROM " + self._raw_table(period) +
            " WHERE trade_date={target_date:Date} AND adjustment={adjustment:String} "
            "AND symbol IN {symbols:Array(String)} FORMAT JSONEachRow"
        )
        rows = []
        symbols = list(symbols)
        for index in range(0, len(symbols), RAW_READ_SYMBOL_BATCH_SIZE):
            rows.extend(self.transport.query_rows(sql, {
                "target_date": target.isoformat(),
                "adjustment": adjustment,
                "symbols": symbols[index:index + RAW_READ_SYMBOL_BATCH_SIZE],
            }))
        for row in rows:
            row["bar_time"] = _parse_bar_time(row["bar_time"])
            row["collected_at"] = utc_time(row["collected_at"])
        return rows

    def _write_raw_rows(self, period, rows):
        if period not in self._deltas:
            name = self._raw_table(period) + "_delta_" + self._token
            self.transport.query_rows("CREATE TABLE " + name + " AS " + self._raw_table(period), {})
            self._deltas[period] = name
        self._insert(self._deltas[period], RAW_COLUMNS, rows)
        self._changed[period] += len(rows)

    def _partition_stats(self, table, part):
        return self.transport.query_rows(
            "/* qmt:partition-stats */ SELECT count() AS rows, "
            "uniqExact(tuple(" + KEY_SQL + ")) AS keys FROM " + table +
            " WHERE _partition_id={part:String} FORMAT JSONEachRow", {"part": part})[0]

    def _prepare_partitions(self):
        prepared = []
        columns = ", ".join(RAW_COLUMNS)
        for period, delta in self._deltas.items():
            live = self._raw_table(period)
            part = partition_id(period, self._target)
            before = self._partition_stats(live, part)
            if int(before["rows"]) != int(before["keys"]):
                raise ReconcileError("live partition has duplicate keys")
            candidate = live + "_candidate_" + self._token
            backup = live + "_before_" + self._token
            for table in (candidate, backup):
                self.transport.query_rows("CREATE TABLE " + table + " AS " + live, {})
            if int(before["rows"]):
                self.transport.query_rows(
                    "ALTER TABLE " + backup + " ATTACH PARTITION ID '" + part + "' FROM " + live, {})
            if int(before["rows"]) == 0:
                # No prior bars to merge: attach the already written delta parts.
                # The exact comparison below still verifies the candidate content.
                self.transport.query_rows(
                    "ALTER TABLE " + candidate + " ATTACH PARTITION ID '" + part +
                    "' FROM " + delta, {})
            else:
                self.transport.query_rows(
                    "/* qmt:merge-current */ INSERT INTO " + candidate + " (" + columns + ") "
                    "SELECT " + columns + " FROM " + live + " WHERE _partition_id={part:String} "
                    "AND (" + KEY_SQL + ") NOT IN (SELECT " + KEY_SQL + " FROM " + delta + ") "
                    "UNION ALL SELECT " + columns + " FROM " + delta +
                    " SETTINGS async_insert=0, wait_for_async_insert=1",
                    {"part": part},
                )
            stats = self._partition_stats(candidate, part)
            if int(stats["rows"]) != int(stats["keys"]):
                raise ReconcileError("prepared partition has duplicate keys")
            # Exact whole-partition comparison, not a probabilistic aggregate checksum.
            desired = ("SELECT " + columns + " FROM " + live +
                       " WHERE _partition_id={part:String} AND (" + KEY_SQL +
                       ") NOT IN (SELECT " + KEY_SQL + " FROM " + delta +
                       ") UNION ALL SELECT " + columns + " FROM " + delta)
            self._assert_same(candidate, part, desired)
            self._candidates[period] = candidate
            prepared.append({"period": period, "live": live, "candidate": candidate,
                             "backup": backup, "delta": delta, "partition": part,
                             "before_rows": int(before["rows"]), "rows": int(stats["rows"])})
        return prepared

    def _assert_same(self, table, part, desired):
        columns = ", ".join(RAW_COLUMNS)
        actual = "SELECT " + columns + " FROM " + table + " WHERE _partition_id={part:String}"
        rows = self.transport.query_rows(
            "/* qmt:partition-exact */ WITH wanted AS (" + desired + "), actual AS (" + actual +
            ") SELECT (SELECT count() FROM (SELECT * FROM wanted EXCEPT ALL SELECT * FROM actual)) "
            "+ (SELECT count() FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM wanted)) "
            "AS differences FORMAT JSONEachRow", {"part": part})
        if int(rows[0]["differences"]):
            raise ReconcileError("partition exact comparison failed")

    def _reconcile(self, manifest, validation, universe, expected_path, *, required_state="LOADING"):
        history = self._ledger_rows(manifest["run_id"])
        if not history or history[-1]["state"] != required_state:
            raise ReconcileError("reconcile ledger state mismatch")
        prepared = self._prepare_partitions() if required_state == "LOADING" else []
        tables = [self._candidates.get(p, self._raw_table(p))
                  if required_state == "LOADING" else self._raw_table(p) for p in PERIODS]
        target_date = datetime.strptime(
            manifest["target_trade_date"], "%Y%m%d"
        ).date().isoformat()
        diff = self._current_signature_diff(tables, target_date, expected_path, universe)
        if int(diff["expected_only"]) or int(diff["actual_only"]):
            raise ReconcileError("current bars do not match sealed source plan")
        routes = {}
        with expected_path.open(encoding="utf-8") as handle:
            for line in handle:
                row = json.loads(line)
                key = row["period"] + "/" + row["adjustment"]
                summary = routes.setdefault(key, {"row_count": 0, "symbols": set(),
                    "min_bar_time": row["bar_time"], "max_bar_time": row["bar_time"]})
                summary["row_count"] += 1
                summary["symbols"].add(row["symbol"])
                summary["min_bar_time"] = min(summary["min_bar_time"], row["bar_time"])
                summary["max_bar_time"] = max(summary["max_bar_time"], row["bar_time"])
        current_rows_by_route = {
            f"{entry['period']}/{entry['adjustment']}": int(
                entry.get("current_row_count", entry["row_count"])
            )
            for entry in manifest["files"]
        }
        route_rows, statistics = {}, []
        for coverage in validation["route_coverages"]:
            key = coverage["period"] + "/" + coverage["adjustment"]
            summary = routes.get(key, {"row_count": 0, "symbols": set(),
                "min_bar_time": None, "max_bar_time": None})
            expected_symbols = set(universe["symbols"]) - set(coverage["empty_symbols"]) - set(coverage["missing_symbols"])
            if (summary["symbols"] != expected_symbols
                    or summary["row_count"] != current_rows_by_route[key]):
                raise ReconcileError("current-state route coverage mismatch")
            route_rows[key] = summary["row_count"]
            statistics.append({"period": coverage["period"], "adjustment": coverage["adjustment"],
                "row_count": summary["row_count"], "distinct_symbols": len(summary["symbols"]),
                "min_bar_time": (None if summary["min_bar_time"] is None else
                                 _parse_bar_time(summary["min_bar_time"]).isoformat()),
                "max_bar_time": (None if summary["max_bar_time"] is None else
                                 _parse_bar_time(summary["max_bar_time"]).isoformat())})
        result = {"status": "PASS", "storage_contract": SCHEMA_MARKER,
                  "source_collected_at": _parse_datetime(manifest["collection_completed_at"]).astimezone(timezone.utc).isoformat(),
                  "actual_routes": sorted(route_rows), "route_rows": route_rows,
                  "row_count": sum(route_rows.values()), "duplicates": 0,
                  "exact_signature_diff": dict(diff), "route_statistics": statistics,
                  "file_count": manifest["file_count"], "byte_count": manifest["byte_count"],
                  "universe_snapshot_id": manifest["universe_snapshot_id"]}
        if required_state == "LOADING":
            self._publication = {"manifest": manifest, "validation": validation,
                                 "reconciliation": result, "partitions": prepared}
            self._persist_publication(self._publication)
        return result

    def _current_signature_diff(self, tables, target_date, expected_path, universe):
        return self.transport.current_signature_diff(tables, target_date, expected_path)

    def _commit_raw_write(self, manifest, validation, reconciliation):
        payload = self._publication
        if not self.journal_path.exists():
            raise ReconcileError("durable publication journal is absent")
        self._apply_partitions(payload)

    def _persist_publication(self, payload):
        atomic_json(
            self.journal_path,
            {"payload": payload, "sha256": canonical_sha256(payload)},
        )
        self._sync_directory()

    def _apply_partitions(self, payload):
        for item in payload["partitions"]:
            # Restrict persistent-journal SQL identifiers to this database and run token.
            live = self._raw_table(item["period"])
            if item["live"] != live or item["partition"] != partition_id(
                    item["period"], payload["manifest"]["target_trade_date"]):
                raise ReconcileError("invalid publication target")
            candidate = item["candidate"]
            suffix = candidate.removeprefix(live + "_candidate_")
            if len(suffix) != 32 or any(c not in "0123456789abcdef" for c in suffix):
                raise ReconcileError("invalid publication candidate")
            part = item["partition"]
            stats = self._partition_stats(candidate, part)
            if int(stats["rows"]) != item["rows"] or int(stats["keys"]) != item["rows"]:
                raise ReconcileError("prepared partition missing or corrupt")
            self.transport.query_rows(
                "ALTER TABLE " + live + " REPLACE PARTITION ID '" + part + "' FROM " + candidate, {})
            self._assert_same(live, part, "SELECT " + ", ".join(RAW_COLUMNS) +
                              " FROM " + candidate + " WHERE _partition_id={part:String}")

    def _finish_raw_write(self):
        if self.journal_path.exists():
            # Preserve recovery evidence and backup names; never delete backup tables here.
            destination = self.journal_path.with_name(self.journal_path.name + ".done." + uuid.uuid4().hex)
            os.replace(self.journal_path, destination)
            self._sync_directory()

    def _sync_directory(self):
        if os.name == "posix":
            descriptor = os.open(self.journal_path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
