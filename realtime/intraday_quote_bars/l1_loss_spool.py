"""Bounded, independently retained local spool for planned L1 WAL losses.

The spool never deletes incidents and is not the ClickHouse exception table.
The caller must use an OS-backed local fence and provision a private directory.
An incident marked PLANNED is not proof its associated eviction committed.
"""
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import time

from realtime.intraday_quote_bars.l1_minute_wal import WalLoss, _sync_directory


class LossSpoolError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class LossIncident:
    incident_id: str
    recorded_at_utc_ns: int
    loss: WalLoss
    state: str


class L1LossSpool:
    durable = True

    def __init__(self, *, root: Path, session_id: str, generation: int, fence,
                 max_records: int, max_payload_bytes: int, max_disk_bytes: int, min_free_bytes: int):
        if (not isinstance(root, Path) or not root.is_absolute()
                or not re.fullmatch(r'l1-exception-spool-[A-Za-z0-9_-]{1,64}', root.name)
                or not isinstance(session_id, str) or not session_id or len(session_id) > 128
                or type(generation) is not int or not 0 < generation < 2**63
                or not callable(getattr(fence, 'hold', None))
                or type(max_records) is not int or not 1 <= max_records <= 1_000_000
                or type(max_payload_bytes) is not int or max_payload_bytes <= 0
                or type(max_disk_bytes) is not int or max_disk_bytes < 8 * 1024 * 1024
                or max_payload_bytes > max_disk_bytes // 2 - 1024 * 1024
                or type(min_free_bytes) is not int or min_free_bytes < 0):
            raise LossSpoolError('invalid exception spool configuration')
        if root.is_symlink() or any(parent.is_symlink() for parent in root.parents):
            raise LossSpoolError('exception spool path contains a symlink')
        self.storage_root = root
        self._session, self._generation, self._fence = session_id, generation, fence
        self.source_identity = (session_id, generation)
        self._max_records, self._max_payload_bytes = max_records, max_payload_bytes
        self._max_disk_bytes, self._min_free_bytes = max_disk_bytes, min_free_bytes
        self._reserve_bytes = max_disk_bytes // 2 + 1024 * 1024
        self._closed = False
        with fence.hold():
            root.mkdir(mode=0o700, parents=True, exist_ok=True)
            info = root.stat()
            if (not stat.S_ISDIR(info.st_mode) or (os.name == 'posix' and
                    (info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) & 0o077))):
                raise LossSpoolError('private exception spool directory required')
            marker = root / 'ownership.json'
            allowed = {'ownership.json', 'l1-exceptions.sqlite3', 'l1-exceptions.sqlite3-journal'}
            if any(item.name not in allowed or item.is_symlink() for item in root.iterdir()):
                raise LossSpoolError('exception spool ownership directory contains unrelated objects')
            expected = {'schema': 'l1-exception-spool.v3', 'session_id': session_id, 'generation': generation}
            if marker.exists():
                try:
                    if json.loads(marker.read_text(encoding='utf8')) != expected:
                        raise LossSpoolError('exception spool ownership marker mismatch')
                except (OSError, ValueError) as exc:
                    raise LossSpoolError('invalid exception spool ownership marker') from exc
            else:
                if any(root.iterdir()):
                    raise LossSpoolError('exception spool ownership marker missing')
                with marker.open('x', encoding='utf8') as handle:
                    json.dump(expected, handle, sort_keys=True, separators=(',', ':'))
                    handle.flush()
                    os.fsync(handle.fileno())
                _sync_directory(root)
            self._check_disk()
            self._db = sqlite3.connect(root / 'l1-exceptions.sqlite3', timeout=0.1, isolation_level=None)
            try:
                if self._db.execute('PRAGMA journal_mode=DELETE').fetchone()[0].lower() != 'delete':
                    raise LossSpoolError('unsupported exception spool journal mode')
                self._db.execute('PRAGMA synchronous=FULL')
                self._db.execute('PRAGMA temp_store=MEMORY')
                page_size = int(self._db.execute('PRAGMA page_size').fetchone()[0])
                pages = max(1, (max_disk_bytes // 2 - 1024 * 1024) // page_size)
                effective = int(self._db.execute(f'PRAGMA max_page_count={pages}').fetchone()[0])
                if effective > pages:
                    raise LossSpoolError('existing exception spool exceeds page budget')
                self._db.execute('''CREATE TABLE IF NOT EXISTS incidents (
                    incident_id TEXT PRIMARY KEY, recorded_at_utc_ns INTEGER NOT NULL, payload TEXT NOT NULL,
                    state TEXT NOT NULL CHECK(state IN ('PLANNED','APPLIED')),
                    synced_state TEXT NOT NULL CHECK(synced_state IN ('','PLANNED','APPLIED')))''')
                if self._db.execute('PRAGMA quick_check(1)').fetchone()[0] != 'ok':
                    raise LossSpoolError('exception spool database integrity check failed')
                count, used = self._db.execute('SELECT count(), COALESCE(sum(length(CAST(payload AS BLOB))),0) FROM incidents').fetchone()
                if count > max_records or used > max_payload_bytes:
                    raise LossSpoolError('existing exception spool exceeds configured capacity')
                _sync_directory(root)
            except Exception:
                self._db.close()
                raise

    def _check_disk(self):
        if shutil.disk_usage(self.storage_root).free < self._min_free_bytes + self._reserve_bytes:
            raise LossSpoolError('exception spool free-disk reserve unavailable')
        total = 0
        for item in self.storage_root.iterdir():
            if item.is_file():
                info = item.stat()
                total += max(info.st_size, getattr(info, 'st_blocks', 0) * 512)
        if total > self._max_disk_bytes:
            raise LossSpoolError('exception spool disk budget exceeded')

    @contextmanager
    def _transaction(self):
        if self._closed:
            raise LossSpoolError('exception spool is closed')
        with self._fence.hold():
            self._check_disk()
            self._db.execute('BEGIN IMMEDIATE')
            try:
                yield
                self._db.execute('COMMIT')
            except Exception:
                if self._db.in_transaction:
                    self._db.execute('ROLLBACK')
                raise

    def _encode(self, loss: WalLoss) -> str:
        if (not isinstance(loss, WalLoss) or not isinstance(loss.symbol, str)
                or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', loss.symbol)
                or any(type(x) is not int or not 0 < x < 2**63 for x in
                       (loss.minute, loss.first_sequence, loss.last_sequence, loss.count))
                or loss.last_sequence < loss.first_sequence
                or loss.count > loss.last_sequence - loss.first_sequence + 1
                or loss.reason not in {'WINDOW_EXPIRED', 'CAPACITY_EVICTION', 'CAPACITY_REJECTED'}
                or loss.phase != 'PLANNED'):
            raise LossSpoolError('invalid planned loss')
        body = dict(session_id=self._session, generation=self._generation, loss=asdict(loss))
        return json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=True)

    def id_for(self, loss: WalLoss) -> str:
        return sha256(self._encode(loss).encode()).hexdigest()

    def record(self, loss: WalLoss) -> bool:
        encoded = self._encode(loss)
        incident_id = self.id_for(loss)
        with self._transaction():
            existing = self._db.execute('SELECT payload FROM incidents WHERE incident_id=?', (incident_id,)).fetchone()
            if existing is not None:
                if existing[0] != encoded:
                    raise LossSpoolError('exception incident identity conflict')
                return True
            count, used = self._db.execute('SELECT count(), COALESCE(sum(length(CAST(payload AS BLOB))),0) FROM incidents').fetchone()
            if count >= self._max_records or used + len(encoded.encode()) > self._max_payload_bytes:
                raise LossSpoolError('exception spool capacity exhausted')
            self._db.execute('INSERT INTO incidents VALUES(?,?,?,?,?)', (incident_id, time.time_ns(), encoded, 'PLANNED', ''))
            return True

    def mark_applied(self, incident_id: str) -> bool:
        if not isinstance(incident_id, str) or not re.fullmatch(r'[0-9a-f]{64}', incident_id):
            raise LossSpoolError('invalid incident id')
        with self._transaction():
            row = self._db.execute('SELECT state,payload FROM incidents WHERE incident_id=?', (incident_id,)).fetchone()
            if row is None:
                raise LossSpoolError('planned incident is missing')
            if sha256(row[1].encode()).hexdigest() != incident_id:
                raise LossSpoolError('exception incident checksum mismatch')
            self._db.execute("UPDATE incidents SET state='APPLIED' WHERE incident_id=?", (incident_id,))
            return True

    def mark_synced(self, incident_id: str, *, expected_state: str) -> bool:
        if (not isinstance(incident_id, str) or not re.fullmatch(r'[0-9a-f]{64}', incident_id)
                or expected_state not in {'PLANNED', 'APPLIED'}):
            raise LossSpoolError('invalid incident sync acknowledgement')
        with self._transaction():
            row = self._db.execute('SELECT state,payload FROM incidents WHERE incident_id=?', (incident_id,)).fetchone()
            if row is None or sha256(row[1].encode()).hexdigest() != incident_id:
                raise LossSpoolError('incident missing or checksum mismatch')
            if row[0] != expected_state:
                return False
            self._db.execute('UPDATE incidents SET synced_state=? WHERE incident_id=?', (expected_state, incident_id))
            return True

    def pending(self, *, limit: int) -> tuple[LossIncident, ...]:
        return self._read(limit=limit, only_unsynced=False)

    def unsynced(self, *, limit: int) -> tuple[LossIncident, ...]:
        return self._read(limit=limit, only_unsynced=True)

    def _read(self, *, limit: int, only_unsynced: bool) -> tuple[LossIncident, ...]:
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise LossSpoolError('invalid exception read bound')
        with self._transaction():
            where = ' WHERE state != synced_state' if only_unsynced else ''
            rows = self._db.execute('SELECT incident_id,recorded_at_utc_ns,payload,state FROM incidents' + where + ' ORDER BY recorded_at_utc_ns,incident_id LIMIT ?', (limit,)).fetchall()
            incidents = []
            for incident_id, recorded, encoded, state in rows:
                if sha256(encoded.encode()).hexdigest() != incident_id:
                    raise LossSpoolError('exception incident checksum mismatch')
                body = json.loads(encoded)
                if (body.get('session_id'), body.get('generation')) != (self._session, self._generation):
                    raise LossSpoolError('exception incident source identity mismatch')
                incidents.append(LossIncident(incident_id, recorded, WalLoss(**body['loss']), state))
            return tuple(incidents)

    def close(self) -> None:
        if not self._closed:
            with self._fence.hold():
                self._db.close()
                self._closed = True
