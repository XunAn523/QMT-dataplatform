"""ClickHouse batch verification, snapshot pagination and archive retention."""

import json
import re
import time
from datetime import date
from importlib.resources import files
from uuid import uuid4

import clickhouse_connect

from .records import ArchiveError, IntegrityError, canonical, sha


def new_generation():
    return 'qmt_l2_fit_' + uuid4().hex

TABLES = ("fit_runs", "fit_records", "book_outputs", "input_controls", "archive_batches")
COLUMNS = ("batch_id", "trading_day", "seq", "ordinal", "content_sha256", "payload")
DDL = files(__package__).joinpath("schema_v1.sql").read_text(encoding="utf-8")


def qualified(generation, table):
    if not re.fullmatch(r"qmt_l2_fit_[a-f0-9]{32}", generation) or table not in TABLES:
        raise ValueError("invalid archive table identity")
    return generation + "." + table


def table_rows(batch, records, *, selected=TABLES):
    meta = records[0]["stream"]
    partition = date.fromisoformat(meta["day"])
    tables = {table: [] for table in selected}

    def add(table, seq, ordinal, payload):
        body = canonical(payload)
        tables[table].append((batch["id"], partition, seq, ordinal,
                              sha(body), body.decode("ascii")))

    if "fit_runs" in tables:
        add("fit_runs", batch["first"], 0, meta)
    for row in records:
        seq, body = row["seq"], row["body"]
        if "fit_records" in tables:
            add("fit_records", seq, 0, row)
        if "input_controls" in tables:
            control = body if row["kind"] == "gap" else {"origin_id": body["origin_id"], "request": body["request"]}
            add("input_controls", seq, 0, control)
        if "book_outputs" in tables and row["kind"] != "gap":
            for ordinal, output in enumerate(body["outputs"]):
                add("book_outputs", seq, ordinal, {
                    "record_id": row["record_id"], "output_ordinal": ordinal, **output,
                })
    if "archive_batches" in tables:
        assert set(tables) == set(TABLES)
        add("archive_batches", batch["first"], 0, {
            "batch": batch["id"], "last": batch["last"], "sha256": batch["digest"],
            "counts": {table: len(rows) for table, rows in tables.items() if table != "archive_batches"},
        })
    return tables


def table_page_rows(batch, records, table):
    if table not in ("book_outputs", "fit_records", "input_controls"):
        raise ValueError("unsupported history page table")
    return table_rows(batch, records, selected=(table,))[table]


class BatchConflict(IntegrityError):
    """A ClickHouse batch contains a data identity outside the verified manifest."""


class ClickHouse:
    def __init__(self, *, host, port, username="default", password="", secure=False, timeout=15):
        self.client = clickhouse_connect.get_client(
            host=host, port=port, username=username, password=password, secure=secure,
            connect_timeout=3, send_receive_timeout=timeout, query_retries=0,
            autogenerate_session_id=False, show_clickhouse_errors=False,
        )

    def close(self):
        self.client.close()

    def create(self, generation):
        qualified(generation, TABLES[0])
        self.client.command(f"CREATE DATABASE IF NOT EXISTS {generation}")
        for table in TABLES:
            self.client.command(DDL.format(database=generation, table=table))

    def read(self, generation, table, batch):
        name = qualified(generation, table)
        rows = self.client.query(
            f"SELECT DISTINCT {','.join(COLUMNS)} FROM {name} "
            "WHERE batch_id={batch:String} ORDER BY seq,ordinal,content_sha256,payload",
            parameters={"batch": batch},
            settings={"max_result_rows": 65536, "max_result_bytes": 128 * 1024 * 1024},
        ).result_rows
        return [tuple(field.decode("ascii") if isinstance(field, bytes) else field for field in row)
                for row in rows]

    def write(self, generation, table, rows):
        if rows:
            self.client.insert(qualified(generation, table), rows, column_names=COLUMNS,
                               settings={"async_insert": 0})

    def read_tables(self, generation, batch):
        """One bounded round trip for the five immutable batch projections."""
        query=' UNION ALL '.join(
            f"SELECT DISTINCT '{table}' AS table_name,{','.join(COLUMNS)} FROM {qualified(generation,table)} "
            'WHERE batch_id={batch:String}' for table in TABLES)
        rows=self.client.query('SELECT * FROM ('+query+') ORDER BY table_name,seq,ordinal,content_sha256,payload',
            parameters={'batch':batch},settings={'max_result_rows':65536,'max_result_bytes':128*1024*1024}).result_rows
        result={table:[] for table in TABLES}
        for row in rows:
            values=tuple(v.decode('ascii') if isinstance(v,bytes) else v for v in row)
            result[values[0]].append(values[1:])
        return result

    def remove(self, generation, batch):
        for table in TABLES:
            self.client.command(
                f"ALTER TABLE {qualified(generation, table)} DELETE WHERE batch_id={{batch:String}}",
                parameters={"batch": batch}, settings={"mutations_sync": 1},
            )


class History:
    def __init__(self, local, target, *, fault=None):
        self.local = local
        self.target = target
        self.fault = fault or (lambda _: None)

    def _generation(self, db):
        active = db.execute("SELECT name FROM generations WHERE active=1").fetchone()
        if not active:
            raise ArchiveError("no active ClickHouse generation")
        return active["name"]

    def initialize(self):
        with self.local.history_writer():
            with self.local.connection() as db:
                active = db.execute("SELECT name FROM generations WHERE active=1").fetchone()
            if active:
                return active["name"]
            generation = new_generation()
            self.target.create(generation)
            with self.local.connection(write=True) as db:
                db.execute("INSERT INTO generations VALUES (?,1)", (generation,))
            return generation

    def _verify(self, generation, batch, tables, *, fill):
        for table, expected in tables.items():
            seen = set(self.target.read(generation, table, batch))
            wanted = set(expected)
            if seen - wanted:
                raise BatchConflict(f"ClickHouse conflict in {table} for {batch}")
            if fill and seen != wanted:
                self.target.write(generation, table, [row for row in expected if row not in seen])
                self.fault(f"after_insert_{table}")
                seen = set(self.target.read(generation, table, batch))
            if seen - wanted:
                raise BatchConflict(f"ClickHouse conflict after insert in {table} for {batch}")
            if seen != wanted:
                raise ArchiveError(f"ClickHouse incomplete batch {batch} in {table}")

    def _promote(self, db, generation, run, shard):
        rows = db.execute(
            "SELECT b.id,b.expired,i.status FROM batches b LEFT JOIN imports i "
            "ON i.batch=b.id AND i.generation=? WHERE b.run=? AND b.shard=? ORDER BY b.first",
            (generation, run, shard),
        )
        for row in rows:
            if row["expired"] or row["status"] == "QUERYABLE":
                continue
            if row["status"] != "VERIFIED":
                break
            publication = db.execute(
                "UPDATE publication_clock SET value=value+1 WHERE singleton=1 RETURNING value"
            ).fetchone()[0]
            db.execute("UPDATE imports SET status='QUERYABLE',published=? WHERE generation=? AND batch=?",
                       (publication, generation, row["id"]))

    def ingest(self, batch_id, generation=None):
        with self.local.history_writer():
            self._ingest(batch_id, generation)

    def _ingest(self, batch_id, generation):
        with self.local.connection(write=True) as db:
            generation = generation or self._generation(db)
            batch = db.execute("SELECT * FROM batches WHERE id=?", (batch_id,)).fetchone()
            if not batch or not batch["parquet_sha"] or batch["expired"]:
                raise ArchiveError("batch must be registered and within retention")
            existing = db.execute("SELECT status FROM imports WHERE generation=? AND batch=?",
                                  (generation, batch_id)).fetchone()
            if existing and existing["status"] == "QUARANTINED":
                raise BatchConflict("batch is quarantined in this generation")
            # Retain evidence of an unconfirmed attempt if the process dies mid-write.
            db.execute("INSERT OR IGNORE INTO imports VALUES (?,?,'PENDING',NULL,NULL)", (generation, batch_id))
            db.execute("UPDATE imports SET status='INGESTING' WHERE generation=? AND batch=? AND published IS NULL",
                       (generation, batch_id))
        try:
            tables = table_rows(batch, self.local.read_parquet(batch))
            self._verify(generation, batch_id, tables, fill=True)
            self.fault("before_verified")
        except Exception as exc:
            status = "QUARANTINED" if isinstance(exc, IntegrityError) else "PENDING"
            with self.local.connection(write=True) as db:
                db.execute("UPDATE imports SET status=?,published=NULL,error=? WHERE generation=? AND batch=?",
                           (status, type(exc).__name__ + ": " + str(exc)[:300], generation, batch_id))
            raise
        if existing is None or existing["status"] != "QUERYABLE":
            with self.local.connection(write=True) as db:
                db.execute("UPDATE imports SET status='VERIFIED',error=NULL WHERE generation=? AND batch=?",
                           (generation, batch_id))
                self._promote(db, generation, batch["run"], batch["shard"])

    def _coverage(self, db, generation, filters, publication):
        streams = []
        for state in db.execute("SELECT * FROM streams ORDER BY run,shard"):
            meta = json.loads(state["meta"])
            if any(meta[key] != value for key, value in filters.items()):
                continue
            archived = queryable = 0
            gaps = []
            for batch in db.execute(
                "SELECT b.*,i.status,i.published FROM batches b LEFT JOIN imports i "
                "ON i.batch=b.id AND i.generation=? WHERE b.run=? AND b.shard=? ORDER BY b.first",
                (generation, state["run"], state["shard"]),
            ):
                gaps.extend(json.loads(batch["gaps"]))
                readable = bool(batch["parquet_sha"] and not batch["error"]
                                and self.local.parquet_path(batch).is_file())
                if batch["expired"]:
                    gaps.append([batch["first"], batch["last"], "expired"])
                elif batch["error"] or (batch["parquet_sha"] and not readable):
                    gaps.append([batch["first"], batch["last"], "Parquet unavailable"])
                if (readable or batch["expired"]) and batch["first"] == archived + 1:
                    archived = batch["last"]
                if batch["first"] == queryable + 1 and (batch["expired"] or (
                    readable and batch["status"] == "QUERYABLE" and batch["published"] <= publication
                )):
                    queryable = batch["last"]
                elif batch["status"] == "QUARANTINED":
                    gaps.append([batch["first"], batch["last"], "ClickHouse quarantined"])
            complete = min([queryable, *(gap[0] - 1 for gap in gaps)])
            streams.append(dict(
                stream=meta, generated=state["durable"] if state["sealed"] else None,
                local_durable=state["durable"], archived_prefix=archived, queryable_prefix=queryable,
                complete_queryable_prefix=complete,
                replicated_committed="N/A", remote_durable="N/A",
                unknown_tail=not bool(state["sealed"]), gaps=sorted(gaps),
            ))
        return streams

    def snapshot(self, *, profile, run=None, day=None, symbol=None, lease_seconds=300):
        if (not isinstance(profile, str) or not profile or type(lease_seconds) is not int
                or not 1 <= lease_seconds <= 3600):
            raise ValueError("Profile and a bounded snapshot lease are required")
        filters = {key: value for key, value in dict(profile=profile, run=run, day=day).items()
                   if value is not None}
        with self.local.connection(write=True) as db:
            generation = self._generation(db)
            publication = db.execute("SELECT value FROM publication_clock WHERE singleton=1").fetchone()[0]
            coverage = self._coverage(db, generation, filters, publication)
            token = uuid4().hex
            expires = int(time.time()) + lease_seconds
            db.execute("DELETE FROM snapshots WHERE expires<=?", (int(time.time()),))
            db.execute("INSERT INTO snapshots VALUES (?,?,?,?,?,?)",
                       (token, generation, publication, json.dumps(dict(filters, symbol=symbol)),
                        json.dumps(coverage), expires))
        return dict(snapshot=token, generation=generation, coverage=coverage, expires=expires)

    def release(self, token):
        with self.local.connection(write=True) as db:
            db.execute("DELETE FROM snapshots WHERE token=?", (token,))

    @staticmethod
    def _symbol(table, value):
        if table == "book_outputs":
            return value["book"].get("symbol")
        if table == "fit_records":
            value = value["body"]
        return value.get("request", {}).get("input", {}).get("symbol")

    def page(self, token, *, table="book_outputs", after=None, limit=100):
        if table not in {"book_outputs", "fit_records", "input_controls"} or not 1 <= limit <= 1000:
            raise ValueError("unsupported table or page size")
        cursor = tuple(after) if after is not None else None
        if cursor is not None and (
            len(cursor) != 4 or not all(isinstance(x, str) for x in cursor[:2])
            or not all(type(x) is int and x >= 0 for x in cursor[2:])
        ):
            raise ValueError("invalid page cursor")
        with self.local.connection() as db:
            db.execute("BEGIN")
            snap = db.execute("SELECT * FROM snapshots WHERE token=? AND expires>?",
                              (token, int(time.time()))).fetchone()
            if not snap:
                raise ArchiveError("unknown or expired snapshot")
            coverage = json.loads(snap["coverage"])
            symbol = json.loads(snap["filters"])["symbol"]
            generation = snap["generation"]
            found = []
            for item in coverage:
                key = item["stream"]["run"], item["stream"]["shard"]
                if cursor and key < cursor[:2]:
                    continue
                batches = db.execute(
                    "SELECT b.*,i.status,i.published FROM batches b LEFT JOIN imports i ON i.batch=b.id "
                    "AND i.generation=? WHERE b.run=? AND b.shard=? AND b.last<=? "
                    "AND b.expired=0 AND b.last>=? ORDER BY b.first",
                    (generation, *key, item["queryable_prefix"],
                     cursor[2] if cursor and key == cursor[:2] else 0),
                )
                for batch in batches:
                    if batch["status"] != "QUERYABLE" or batch["published"] > snap["publication"]:
                        raise ArchiveError("snapshot range no longer verified")
                    expected = table_page_rows(batch, self.local.read_parquet(batch), table)
                    observed = self.target.read(generation, table, batch["id"])
                    if set(observed) != set(expected):
                        raise IntegrityError("snapshot has missing or conflicting ClickHouse rows")
                    for row in observed:
                        identity = (*key, row[2], row[3])
                        if cursor is None or identity > cursor:
                            value = json.loads(row[-1])
                            if symbol is not None and self._symbol(table, value) != symbol:
                                continue
                            found.append((identity, value))
                            if len(found) > limit:
                                break
                    if len(found) > limit:
                        break
                if len(found) > limit:
                    break
            if snap["expires"] <= int(time.time()):
                raise ArchiveError("snapshot expired during read")
        return dict(rows=[value for _, value in found[:limit]],
                    after=list(found[limit-1][0]) if len(found) > limit else None)

    def rebuild(self):
        """Populate an isolated database, then switch the active pointer atomically."""
        with self.local.history_writer():
            with self.local.connection() as db:
                expected = self._generation(db)
            generation = new_generation()
            self.target.create(generation)
            with self.local.connection(write=True) as db:
                db.execute("INSERT INTO generations VALUES (?,0)", (generation,))
        for batch in self.local.batches():
            if not batch["expired"] and batch["parquet_sha"]:
                self.ingest(batch["id"], generation)
        with self.local.history_writer(), self.local.connection(write=True) as db:
            if self._generation(db) != expected:
                raise ArchiveError("active generation changed during rebuild")
            missing = db.execute(
                "SELECT count(*) FROM batches b LEFT JOIN imports i ON i.batch=b.id AND i.generation=? "
                "WHERE b.expired=0 AND b.parquet_sha IS NOT NULL "
                "AND coalesce(i.status,'MISSING') NOT IN ('VERIFIED','QUERYABLE')", (generation,),
            ).fetchone()[0]
            if missing:
                raise ArchiveError("manifest changed during rebuild, retry before switching")
            db.execute("UPDATE generations SET active=0 WHERE name=?", (expected,))
            db.execute("UPDATE generations SET active=1 WHERE name=?", (generation,))
        return generation

    def expire(self, *, trading_day_before, created_before):
        """Expire complete stored ranges and retry physical cleanup after interruption."""
        with self.local.history_writer():
            return self._expire(trading_day_before, created_before)

    def _expire(self, trading_day_before, created_before):
        cut = date.fromisoformat(trading_day_before).isoformat()
        if created_before > time.time():
            raise ValueError("retention cutoff cannot be in the future")
        with self.local.connection(write=True) as db:
            if db.execute("SELECT 1 FROM snapshots WHERE expires>? LIMIT 1", (int(time.time()),)).fetchone():
                raise ArchiveError("release active snapshot leases before retention")
            retired = db.execute(
                "UPDATE batches SET expired=1 WHERE expired=0 AND parquet_sha IS NOT NULL AND created<? "
                "AND EXISTS (SELECT 1 FROM streams s WHERE s.run=batches.run AND s.shard=batches.shard "
                "AND s.sealed=1 AND json_extract(s.meta,'$.day')<?)",
                (created_before, cut),
            ).rowcount
        with self.local.connection() as db:
            batches = db.execute("SELECT * FROM batches WHERE expired=1 AND "
                                 "(journal=1 OR parquet_sha IS NOT NULL)").fetchall()
            for batch in batches:
                for entry in db.execute("SELECT generation FROM imports WHERE batch=?", (batch["id"],)):
                    self.target.remove(entry["generation"], batch["id"])
                if batch["parquet_path"] and not db.execute(
                    "SELECT 1 FROM batches WHERE expired=0 AND parquet_path=? LIMIT 1", (batch["parquet_path"],)
                ).fetchone():
                    self.local.parquet_path(batch).unlink(missing_ok=True)
                self.local._journal_path(batch["id"]).unlink(missing_ok=True)
                with self.local.connection(write=True) as update:
                    update.execute("UPDATE batches SET journal=0,parquet_sha=NULL,parquet_path=NULL,"
                                   "parquet_group=NULL WHERE id=?", (batch["id"],))
        with self.local.connection(write=True) as db:
            for row in db.execute("SELECT run,shard FROM streams"):
                self._promote(db, self._generation(db), row["run"], row["shard"])
        return retired
