"""Durable journal groups and the standalone SQLite/Parquet manifest."""

import ctypes
import json
import os
import shutil
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from realtime.fit_archive.records import (MAX_BYTES, MAX_ROWS, ArchiveError, IntegrityError, batch_identity,
                      canonical, decode, encode, sha)

PARQUET_SCHEMA = pa.schema([
    ("seq", pa.int64()), ("end", pa.int64()), ("record_id", pa.string()),
    ("content_sha256", pa.string()), ("payload", pa.binary()),
], metadata={b"qmt_schema": b"l2_fit_archive.v1"})
MAX_PACK_BYTES = 64 * 1024 * 1024
MAX_PACK_GROUPS = 64

SCHEMA = """
CREATE TABLE IF NOT EXISTS streams (
    run TEXT NOT NULL, shard TEXT NOT NULL, meta TEXT NOT NULL,
    durable INTEGER NOT NULL DEFAULT 0, sealed INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(run, shard)
);
CREATE TABLE IF NOT EXISTS batches (
    id TEXT PRIMARY KEY, run TEXT NOT NULL, shard TEXT NOT NULL, first INTEGER NOT NULL,
    last INTEGER NOT NULL, rows INTEGER NOT NULL, frame_bytes INTEGER NOT NULL,
    digest TEXT NOT NULL, gaps TEXT NOT NULL,
    journal INTEGER NOT NULL DEFAULT 1, parquet_sha TEXT, parquet_path TEXT, parquet_group INTEGER,
    expired INTEGER NOT NULL DEFAULT 0,
    error TEXT, created INTEGER NOT NULL DEFAULT (unixepoch()),
    UNIQUE(run, shard, first), FOREIGN KEY(run, shard) REFERENCES streams(run, shard)
);
CREATE TABLE IF NOT EXISTS generations (
    name TEXT PRIMARY KEY, active INTEGER NOT NULL CHECK(active IN (0,1))
);
CREATE UNIQUE INDEX IF NOT EXISTS active_generation ON generations(active) WHERE active=1;
CREATE TABLE IF NOT EXISTS imports (
    generation TEXT NOT NULL, batch TEXT NOT NULL, status TEXT NOT NULL,
    published INTEGER UNIQUE, error TEXT, PRIMARY KEY(generation, batch)
);
CREATE TABLE IF NOT EXISTS publication_clock (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), value INTEGER NOT NULL
);
INSERT OR IGNORE INTO publication_clock VALUES (1,0);
CREATE TABLE IF NOT EXISTS snapshots (
    token TEXT PRIMARY KEY, generation TEXT NOT NULL, publication INTEGER NOT NULL,
    filters TEXT NOT NULL, coverage TEXT NOT NULL, expires INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS retired_objects (path TEXT PRIMARY KEY);
"""



_WINDOWS_PATH = "\\\\?\\"
_WINDOWS_UNC = _WINDOWS_PATH + "UNC\\"


def _file_path(path, *, traverse=False):
    """Use explicit Win32 paths without changing the manifest's relative paths."""
    if os.name != "nt" or (not traverse and len(str(path)) < 248):
        return path
    value = os.path.abspath(path)
    if value.startswith(_WINDOWS_PATH):
        return Path(value)
    if value.startswith("\\\\"):
        return Path(_WINDOWS_UNC + value[2:])
    return Path(_WINDOWS_PATH + value)


def _without_windows_prefix(path):
    value = str(path)
    if os.name == "nt":
        if value.startswith(_WINDOWS_UNC):
            value = "\\\\" + value[len(_WINDOWS_UNC):]
        elif value.startswith(_WINDOWS_PATH):
            value = value[len(_WINDOWS_PATH):]
    return Path(value)


@contextmanager
def _read_parquet_file(path):
    # Pass an open stream so Arrow doesn't re-normalize the Win32 prefix.
    with _file_path(path).open("rb") as handle, pq.ParquetFile(handle) as parquet:
        yield parquet


def durable_move(source, target):
    """Publish completed files in the same directory."""
    if os.name == "nt":
        move = ctypes.WinDLL("kernel32", use_last_error=True).MoveFileExW
        move.argtypes = (ctypes.c_wchar_p, ctypes.c_wchar_p, ctypes.c_uint)
        move.restype = ctypes.c_int
        if not move(str(_file_path(source)), str(_file_path(target)), 0x8):  # MOVEFILE_WRITE_THROUGH
            raise ctypes.WinError(ctypes.get_last_error())
    else:
        os.rename(source, target)
        descriptor = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


def file_sha(path):
    import hashlib
    with _file_path(path).open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def noop(_):
    pass


class LocalArchive:
    def __init__(self, root, *, reserve_bytes=256 * 1024 * 1024, fault=noop):
        if type(reserve_bytes) is not int or reserve_bytes < 0:
            raise ValueError("invalid free-space reserve")
        self.root = Path(root).resolve()
        self.journal = self.root / "journal"
        self.parquet = self.root / "parquet"
        self.journal.mkdir(parents=True, exist_ok=True)
        self.parquet.mkdir(exist_ok=True)
        self.reserve_bytes = reserve_bytes
        self.fault = fault
        with closing(sqlite3.connect(self.root / "manifest.sqlite3", timeout=30)) as db:
            if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                raise ArchiveError("SQLite WAL unavailable")
            db.execute("PRAGMA synchronous=FULL")
            if db.execute("PRAGMA user_version").fetchone()[0] not in (0, 1):
                raise ArchiveError("unknown manifest version")
            db.executescript("BEGIN IMMEDIATE;\n" + SCHEMA + "\nPRAGMA user_version=1; COMMIT;")

    @contextmanager
    def connection(self, write=False):
        db = sqlite3.connect(self.root / "manifest.sqlite3", timeout=30, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("BEGIN IMMEDIATE" if write else "PRAGMA query_only=ON")
            yield db
            if write:
                db.commit()
        finally:
            db.close()

    @contextmanager
    def history_writer(self):
        """Serialize ClickHouse changes without holding the journal receipt lock."""
        with closing(sqlite3.connect(self.root / "history.lock.sqlite3", timeout=30,
                                     isolation_level=None)) as lock:
            lock.execute("BEGIN IMMEDIATE")
            yield
            lock.rollback()

    def _space(self, needed):
        if shutil.disk_usage(self.root).free < needed + self.reserve_bytes:
            raise OSError("archive free-space budget exceeded")

    def parquet_path(self, batch):
        if isinstance(batch, sqlite3.Row):
            path = batch["parquet_path"]
        else:
            with self.connection() as db:
                row = db.execute("SELECT parquet_path FROM batches WHERE id=?", (batch,)).fetchone()
            path = row["parquet_path"] if row else None
        if not path:
            raise ArchiveError("batch has no registered Parquet path")
        return self._registered_path(path)

    def _registered_path(self, path):
        target = self.root / path
        if not _without_windows_prefix(_file_path(target).resolve()).is_relative_to(
                _without_windows_prefix(self.parquet)):
            raise IntegrityError("manifest path escapes the archive")
        return _file_path(target)

    def _journal_path(self, batch):
        return self.journal / (batch + ".fit")

    def append(self, rows):
        frame = encode(rows)
        with self.connection(write=True) as db:
            batch = self._append(db, rows, frame)
        self.fault("journal_after_commit")
        return batch

    def _append(self, db, rows, frame):
        meta = rows[0]["stream"]
        run, shard = meta["run"], meta["shard"]
        metadata = canonical(meta).decode("ascii")
        db.execute("INSERT OR IGNORE INTO streams(run,shard,meta) VALUES (?,?,?)", (run, shard, metadata))
        state = db.execute("SELECT * FROM streams WHERE run=? AND shard=?", (run, shard)).fetchone()
        if state["meta"] != metadata:
            raise IntegrityError("stream Profile, date or engine mismatch")
        if rows[0]["seq"] <= state["durable"]:
            overlap = db.execute(
                "SELECT * FROM batches WHERE run=? AND shard=? AND last>=? AND first<=? ORDER BY first",
                (run, shard, rows[0]["seq"], rows[-1]["end"]),
            ).fetchall()
            existing = (item for batch in overlap for item in self.read_local(batch)
                        if rows[0]["seq"] <= item["seq"] <= rows[-1]["end"])
            offset = 0
            for row in rows:
                if row["seq"] > state["durable"]:
                    break
                if canonical(row) != canonical(next(existing, None)):
                    raise IntegrityError("conflicting record identity or expired retry")
                offset += 1
            if offset == len(rows):
                return overlap[-1]["id"]
            rows = rows[offset:]
            frame = encode(rows)
        first, last = rows[0]["seq"], rows[-1]["end"]
        if state["sealed"] or first != state["durable"] + 1:
            raise ArchiveError("expected next durable sequence in an open stream")
        batch = batch_identity(meta, first, last)
        target = self._journal_path(batch)
        if target.exists():
            if self._read_frame(target) != frame:
                raise IntegrityError("conflicting unregistered journal group")
        else:
            self._space(len(frame))
            temp = target.with_suffix(".partial")
            with temp.open("wb") as out:
                out.write(frame[:len(frame)//2])
                out.flush()
                self.fault("journal_partial")
                out.write(frame[len(frame)//2:])
                out.flush()
                self.fault("journal_before_sync")
                os.fsync(out.fileno())
                self.fault("journal_after_sync")
            durable_move(temp, target)
            self.fault("journal_after_publish")
        gaps = [[r["seq"], r["end"], r["body"]["reason"]] for r in rows if r["kind"] == "gap"]
        db.execute("INSERT INTO batches(id,run,shard,first,last,rows,frame_bytes,digest,gaps) "
                   "VALUES (?,?,?,?,?,?,?,?,?)",
                   (batch, run, shard, first, last, len(rows), len(frame), sha(frame), json.dumps(gaps)))
        db.execute("UPDATE streams SET durable=? WHERE run=? AND shard=?", (last, run, shard))
        return batch

    @staticmethod
    def _read_frame(path):
        with path.open("rb") as source:
            return source.read(MAX_BYTES + 17)

    def recover(self):
        """Discard only unpublished partial groups and adopt valid published orphans."""
        failures = []
        with self.connection(write=True) as db:
            known = set()
            for row in db.execute("SELECT * FROM batches"):
                known.add(row["id"])
                if row["expired"]:
                    continue
                try:
                    self.read_local(row)
                    if row["parquet_sha"] and row["journal"]:
                        self.read_parquet(row)
                except (ArchiveError, OSError) as exc:
                    db.execute("UPDATE batches SET error=? WHERE id=?", (str(exc), row["id"]))
                    failures.append(row["id"])
            orphans = []
            for path in self.journal.glob("*.fit"):
                if path.stem in known:
                    continue
                frame = self._read_frame(path)
                rows = decode(frame)
                meta = rows[0]["stream"]
                if path.stem != batch_identity(meta, rows[0]["seq"], rows[-1]["end"]):
                    raise IntegrityError("orphan journal filename mismatch")
                orphans.append((meta["run"], meta["shard"], rows[0]["seq"], path))
            for _, _, _, path in sorted(orphans):
                frame = self._read_frame(path)
                self._append(db, decode(frame), frame)
            for path in self.journal.glob("*.partial"):
                path.unlink()
            for path in _file_path(self.parquet, traverse=True).rglob("*.partial"):
                path.unlink()
            self._adopt_parquet(db)
        if failures:
            raise IntegrityError(f"acknowledged group damage: {', '.join(failures[:10])}")
        return len(orphans)

    def _adopt_parquet(self, db):
        known = {row[0] for row in db.execute("SELECT parquet_path FROM batches WHERE parquet_path IS NOT NULL")}
        known.update(row[0] for row in db.execute("SELECT path FROM retired_objects"))
        parquet_root = _file_path(self.parquet, traverse=True)
        for path in parquet_root.rglob("*.parquet"):
            relative = (Path("parquet") / path.relative_to(parquet_root)).as_posix()
            if relative in known:
                continue
            with _read_parquet_file(path) as parquet:
                if not 1 <= parquet.num_row_groups <= MAX_PACK_GROUPS:
                    raise IntegrityError("orphan Parquet group count")
                keys = []
                for index in range(parquet.num_row_groups):
                    metadata = parquet.metadata.row_group(index)
                    if not 1 <= metadata.num_rows <= MAX_ROWS or metadata.total_byte_size > 2 * MAX_PACK_BYTES:
                        raise IntegrityError("orphan Parquet group limit")
                    column = parquet.read_row_group(index, columns=["payload"]).column(0)
                    first, last = json.loads(column[0].as_py()), json.loads(column[-1].as_py())
                    keys.append(batch_identity(first["stream"], first["seq"], last["end"]))
            if path.stem != sha(canonical(keys)):
                raise IntegrityError("orphan Parquet identity mismatch")
            checksum = file_sha(path)
            for index, key in enumerate(keys):
                batch = db.execute("SELECT * FROM batches WHERE id=?", (key,)).fetchone()
                if not batch or batch["expired"] or batch["parquet_sha"]:
                    continue
                self._read_parquet_group(batch, path, index)
                db.execute("UPDATE batches SET parquet_sha=?,parquet_path=?,parquet_group=?,error=NULL WHERE id=?",
                           (checksum, relative, index, key))
            if not db.execute("SELECT 1 FROM batches WHERE parquet_path=?", (relative,)).fetchone():
                db.execute("INSERT OR IGNORE INTO retired_objects VALUES (?)", (relative,))

    def seal(self, run, shard, expected):
        with self.connection(write=True) as db:
            count = db.execute("UPDATE streams SET sealed=1 WHERE run=? AND shard=? AND durable=?",
                               (run, shard, expected)).rowcount
            if not count:
                raise ArchiveError("cannot seal an incomplete stream")

    def _validated(self, batch, rows):
        frame = encode(rows)
        if (sha(frame) != batch["digest"] or len(frame) != batch["frame_bytes"] or len(rows) != batch["rows"]
                or rows[0]["seq"] != batch["first"] or rows[-1]["end"] != batch["last"]):
            raise IntegrityError("manifest and payload differ")
        return rows

    def read_local(self, batch):
        if batch["expired"]:
            raise ArchiveError("archive range expired")
        if batch["journal"]:
            try:
                return self._validated(batch, decode(self._read_frame(self._journal_path(batch["id"]))))
            except (EOFError, OSError) as exc:
                raise IntegrityError("acknowledged journal group missing or truncated") from exc
        return self.read_parquet(batch)

    @staticmethod
    def _arrow_rows(rows):
        return [dict(seq=r["seq"], end=r["end"], record_id=r["record_id"],
                     content_sha256=r["content_sha256"], payload=canonical(r)) for r in rows]

    def read_parquet(self, batch):
        if batch["expired"] or not batch["parquet_sha"]:
            raise ArchiveError("batch is outside the registered Parquet coverage")
        path = self.parquet_path(batch)
        return self._read_parquet_group(batch, path, batch["parquet_group"], verify_file=True)

    def _read_parquet_group(self, batch, path, group, *, verify_file=False):
        try:
            if verify_file and file_sha(path) != batch["parquet_sha"]:
                raise IntegrityError("Parquet file checksum mismatch")
            with _read_parquet_file(path) as parquet:
                if not parquet.schema_arrow.equals(PARQUET_SCHEMA, check_metadata=True):
                    raise IntegrityError("Parquet schema mismatch")
                if group >= parquet.num_row_groups or parquet.metadata.row_group(group).num_rows != batch["rows"]:
                    raise IntegrityError("Parquet row count mismatch")
                columns = parquet.read_row_group(group).to_pylist()
            rows = self._validated(batch, [json.loads(row["payload"]) for row in columns])
            if columns != self._arrow_rows(rows):
                raise IntegrityError("Parquet index or payload differs from canonical content")
            return rows
        except (OSError, ValueError, TypeError, KeyError) as exc:
            raise IntegrityError("registered Parquet unreadable") from exc

    def archive(self, batch_id):
        self._archive_pack([batch_id])

    def _archive_pack(self, batch_ids):
        try:
            # File conversion and full validation must not hold the journal's
            # SQLite writer lock. Serialize archive/history maintenance separately.
            with self.history_writer():
                pending = []
                with self.connection() as db:
                    batches = [db.execute("SELECT * FROM batches WHERE id=?", (key,)).fetchone() for key in batch_ids]
                for batch in batches:
                    if not batch or batch["expired"]:
                        raise ArchiveError("no active journal receipt")
                    if batch["parquet_sha"]:
                        self.read_parquet(batch)
                    else:
                        pending.append(batch)
                prepared = self._prepare_pack(pending) if pending else None
                with self.connection(write=True) as db:
                    # Retention uses history_writer too. Revalidate immutable
                    # identities before publishing the catalog receipt anyway.
                    for batch in batches:
                        current = db.execute("SELECT * FROM batches WHERE id=?", (batch["id"],)).fetchone()
                        if (not current or current["expired"] or any(current[k] != batch[k] for k in
                                ("digest", "first", "last", "rows", "frame_bytes", "parquet_sha", "parquet_path", "parquet_group"))):
                            raise ArchiveError("archive receipt changed during conversion")
                    if prepared:
                        self._register_pack(db, pending, *prepared)
                    db.executemany("UPDATE batches SET error=NULL WHERE id=?", [(b["id"],) for b in batches])
        except (IntegrityError, OSError) as exc:
            with self.connection(write=True) as db:
                db.executemany("UPDATE batches SET error=? WHERE id=?", [(str(exc), key) for key in batch_ids])
            raise

    @staticmethod
    def _partition(row):
        return row["day"], sha(row["shard"].encode("ascii"))[0]

    def _publish_pack(self, db, batches):
        self._register_pack(db, batches, *self._prepare_pack(batches))

    def _prepare_pack(self, batches):
        # Decoded Python objects can be many times larger than their JSON. Keep
        # one journal group live, never an entire 64 MiB pack of object graphs.
        first = self.read_local(batches[0])
        day, bucket = self._partition(first[0]["stream"])
        total = sum(batch["frame_bytes"] for batch in batches)
        if len(batches) > MAX_PACK_GROUPS or total > MAX_PACK_BYTES:
            raise ArchiveError("Parquet pack limit exceeded")
        key = sha(canonical([b["id"] for b in batches]))
        target = self.parquet / f"day={day}" / "kind=decision_bundle" / f"bucket={bucket}" / (key + ".parquet")
        physical = _file_path(target)
        if not physical.exists():
            self._space(2 * total + 64 * 1024)
            physical.parent.mkdir(parents=True, exist_ok=True)
            temp = physical.with_suffix(".partial")
            with temp.open("wb") as handle:
                with pq.ParquetWriter(handle, PARQUET_SCHEMA, compression="zstd") as writer:
                    for index, batch in enumerate(batches):
                        group = first if index == 0 else self.read_local(batch)
                        first = None
                        if self._partition(group[0]["stream"]) != (day, bucket):
                            raise IntegrityError("Parquet pack crosses archive partitions")
                        writer.write_table(pa.Table.from_pylist(self._arrow_rows(group), schema=PARQUET_SCHEMA))
                        del group
                handle.flush()
                os.fsync(handle.fileno())
            self.fault("parquet_before_publish")
            durable_move(temp, physical)
            self.fault("parquet_after_publish")
        with _read_parquet_file(physical) as parquet:
            if parquet.num_row_groups != len(batches):
                raise IntegrityError("Parquet pack group count mismatch")
        checksum = file_sha(target)
        relative = target.relative_to(self.root).as_posix()
        first = None
        for index, batch in enumerate(batches):
            group = self._read_parquet_group(batch, target, index)
            if self._partition(group[0]["stream"]) != (day, bucket):
                raise IntegrityError("Parquet pack crosses archive partitions")
            del group
        return checksum, relative

    @staticmethod
    def _register_pack(db, batches, checksum, relative):
        for index, batch in enumerate(batches):
            db.execute("UPDATE batches SET parquet_sha=?,parquet_path=?,parquet_group=?,error=NULL WHERE id=?",
                       (checksum, relative, index, batch["id"]))

    def _pack_plan(self, *, archived):
        condition = "IS NOT NULL" if archived else "IS NULL"
        sql = (
            "SELECT b.*,json_extract(s.meta,'$.day') day FROM batches b JOIN streams s "
            "ON s.run=b.run AND s.shard=b.shard WHERE b.expired=0 AND b.parquet_sha "
            + condition + " ORDER BY day,b.run,b.shard,b.first"
        )
        packs = {}
        previous_day = None
        with self.connection() as db:
            for row in db.execute(sql):
                day, bucket = self._partition(row)
                if previous_day is not None and day != previous_day:
                    yield from (items for items, _ in packs.values())
                    packs.clear()
                previous_day = day
                items, size = packs.get(bucket, ([], 0))
                count = row["frame_bytes"]
                if items and (size + count > MAX_PACK_BYTES or len(items) == MAX_PACK_GROUPS):
                    yield items
                    items, size = [], 0
                items.append(row)
                packs[bucket] = items, size + count
        yield from (items for items, _ in packs.values())

    def archive_pending(self):
        archived = 0
        for items in self._pack_plan(archived=False):
            self._archive_pack([row["id"] for row in items])
            archived += len(items)
        return archived

    def compact(self):
        with self.history_writer():
            return self._compact()

    def _compact(self):
        switched = 0
        for items in self._pack_plan(archived=True):
            if len({r["parquet_path"] for r in items}) < 2:
                continue
            with self.connection(write=True) as db:
                batches = [db.execute("SELECT * FROM batches WHERE id=?", (r["id"],)).fetchone() for r in items]
                if any(b["expired"] or b["parquet_path"] != item["parquet_path"]
                       for b, item in zip(batches, items)):
                    continue
                self._publish_pack(db, batches)
                db.executemany("INSERT OR IGNORE INTO retired_objects VALUES (?)",
                               [(b["parquet_path"],) for b in batches])
                switched += len(batches)
        return switched

    def collect_retired(self):
        with self.connection(write=True) as db:
            if db.execute("SELECT 1 FROM snapshots WHERE expires>unixepoch() LIMIT 1").fetchone():
                raise ArchiveError("release active snapshot leases before collecting old files")
            paths = db.execute("SELECT path FROM retired_objects WHERE NOT EXISTS "
                               "(SELECT 1 FROM batches WHERE parquet_path=retired_objects.path)").fetchall()
            for row in paths:
                self._registered_path(row["path"]).unlink(missing_ok=True)
                db.execute("DELETE FROM retired_objects WHERE path=?", (row["path"],))
            return len(paths)

    def batches(self):
        with self.connection() as db:
            return db.execute("SELECT * FROM batches ORDER BY run,shard,first").fetchall()

    def usage(self):
        return {**{key: sum(path.stat().st_size for path in _file_path(folder, traverse=True).rglob("*") if path.is_file())
                   for key, folder in (("journal_bytes", self.journal), ("parquet_bytes", self.parquet))},
                "free_bytes": shutil.disk_usage(self.root).free, "reserve_bytes": self.reserve_bytes}

    def prune_journal(self, *, before):
        """Only retire verified archive copies older than the recovery window."""
        with self.connection(write=True) as db:
            keep = db.execute("SELECT * FROM batches WHERE journal=1 AND parquet_sha IS NOT NULL "
                              "AND expired=0 AND created<?", (before,)).fetchall()
            for batch in keep:
                self.read_parquet(batch)
                db.execute("UPDATE batches SET journal=0 WHERE id=?", (batch["id"],))
        with self.connection(write=True) as db:
            for row in db.execute("SELECT id FROM batches WHERE journal=0"):
                self._journal_path(row["id"]).unlink(missing_ok=True)
        return len(keep)


def new_generation():
    return "qmt_l2_fit_" + uuid4().hex
