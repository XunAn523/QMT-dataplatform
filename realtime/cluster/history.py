"""Verified replicated ClickHouse history projection backed by committed manifests."""

from clickhouse_connect.driver.exceptions import ClickHouseError

from realtime.fit_archive.history import COLUMNS, DDL, TABLES, qualified, table_rows
from realtime.fit_archive.records import digest, identifier
from .coordination import Unavailable
from .wire import Conflict, integer


def rows_hash(tables):
    return digest({table: [[batch, day.isoformat(), seq, ordinal, content, payload]
                           for batch, day, seq, ordinal, content, payload in rows]
                   for table, rows in tables.items()})


class ReplicatedHistory:
    def __init__(self, archive, generation, replicas, *, quorum, quorum_timeout_ms=10000):
        qualified(generation, TABLES[0])
        self.archive = archive
        self.generation = generation
        self.replicas = {identifier(key): value for key, value in replicas.items()}
        if type(quorum) is not int or not 2 <= quorum <= len(self.replicas):
            raise ValueError("history requires multiple replicas and a synchronous insertion quorum")
        self.quorum = quorum
        self.quorum_timeout_ms = integer(quorum_timeout_ms)
        self.receipt_key = digest([generation, sorted(self.replicas), quorum])

    def bootstrap(self):
        for backend in self.replicas.values():
            backend.client.command(f"CREATE DATABASE IF NOT EXISTS {self.generation}")
            for table in TABLES:
                ddl = DDL.format(database=self.generation, table=table).replace(
                    "ENGINE = MergeTree", "ENGINE = ReplicatedMergeTree("
                    f"'/qmt/history/{self.generation}/{table}', '{{replica}}')")
                backend.client.command(ddl)

    def verify_topology(self, replica, backend):
        rows = backend.client.query(
            "SELECT table,replica_name,zookeeper_path FROM system.replicas WHERE database={db:String}",
            parameters={"db": self.generation}).result_rows
        expected = {(table, replica, f"/qmt/history/{self.generation}/{table}") for table in TABLES}
        if set(map(tuple, rows)) != expected:
            raise Conflict("history replica identity or Keeper path differs")

    def import_batch(self, term, batch_id):
        manifest = self.archive.lookup(batch_id)
        if manifest is None or manifest.scope != term.scope or manifest.profile != term.profile:
            raise Conflict("history projection requires a matching committed manifest")
        tables = table_rows(manifest.batch(), self.archive.read(manifest))
        checksum = rows_hash(tables)
        try:
            with self.archive.store.guard(term) as db:
                for replica, backend in self.replicas.items():
                    self.verify_topology(replica, backend)
                leader = next(iter(self.replicas.values()))
                for table, wanted in tables.items():
                    rows = set(leader.read(self.generation, table, batch_id))
                    if not rows <= set(wanted):
                        raise Conflict("history target contains conflicting logical rows")
                    absent = [row for row in wanted if row not in rows]
                    if absent:
                        leader.client.insert(qualified(self.generation, table), absent, column_names=COLUMNS,
                                             settings={"async_insert": 0, "insert_quorum": self.quorum,
                                                       "insert_quorum_timeout": self.quorum_timeout_ms})
                for backend in self.replicas.values():
                    for table, wanted in tables.items():
                        if backend.read(self.generation, table, batch_id) != wanted:
                            raise Unavailable("history replica does not cover the exact committed batch")
                db.execute("INSERT INTO qmt_cluster.queryable VALUES (%s,%s,%s) "
                           "ON CONFLICT (batch_id,replica_set) DO UPDATE "
                           "SET projection_sha256=excluded.projection_sha256 "
                           "WHERE qmt_cluster.queryable.projection_sha256=excluded.projection_sha256",
                           (batch_id, checksum, self.receipt_key))
                if db.execute("SELECT projection_sha256 FROM qmt_cluster.queryable "
                              "WHERE batch_id=%s AND replica_set=%s", (batch_id, self.receipt_key)).fetchone() != (checksum,):
                    raise Conflict("history receipt already contains another projection")
        except (ClickHouseError, OSError) as exc:
            raise Unavailable("history insertion or replica readback is unconfirmed") from exc
        return checksum

    def read_batch(self, batch_id, table):
        qualified(self.generation, table)
        with self.archive.store.transaction(write=False) as db:
            row = db.execute("SELECT projection_sha256 FROM qmt_cluster.queryable "
                             "WHERE batch_id=%s AND replica_set=%s", (batch_id, self.receipt_key)).fetchone()
            if row is None:
                raise Unavailable("batch has no verified replica receipt")
        manifest = self.archive.lookup(batch_id)
        tables = table_rows(manifest.batch(), self.archive.read(manifest))
        if row != (rows_hash(tables),):
            raise Conflict("history receipt and committed archive differ")
        for replica, backend in self.replicas.items():
            try:
                self.verify_topology(replica, backend)
                result = backend.read(self.generation, table, batch_id)
                if result == tables[table]:
                    return result
            except (ClickHouseError, OSError, Conflict):
                continue
        raise Unavailable("no replica can prove the requested batch")
