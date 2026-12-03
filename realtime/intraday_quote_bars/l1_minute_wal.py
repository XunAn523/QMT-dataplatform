"""Dedicated, bounded two-minute L1 SQLite spool candidate.

Only call from an isolated persistence worker, never an SDK callback. The
caller must hold an OS-backed fence and provide a genuinely durable loss sink.
The marker, database and lock authority must be in dedicated private paths.
No ClickHouse write or day-end deletion is performed by this module.
"""
from contextlib import contextmanager
from itertools import islice
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import re
import time

from realtime.intraday_quote_bars.l1_input_stage import decode_buffered_l1
from realtime.intraday_quote_bars.two_minute_buffer import L1Fact, _fact_minute


class MinuteWalError(RuntimeError):
    pass


class MinuteWalBatchError(MinuteWalError):
    def __init__(self, committed_prefix):
        super().__init__('WAL ready batch stopped after a durable prefix')
        self.committed_prefix = tuple(committed_prefix)


def _sync_directory(root: Path) -> None:
    if os.name == 'posix':
        descriptor = os.open(root, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


@dataclass(frozen=True, slots=True)
class WalLoss:
    symbol: str
    minute: int
    first_sequence: int
    last_sequence: int
    count: int
    reason: str
    phase: str = 'PLANNED'


class L1MinuteWal:
    def __init__(self, *, root: Path, session_id: str, generation: int, symbols: tuple[str, ...], fence, loss_sink,
                 max_items: int, max_payload_bytes: int, max_disk_bytes: int, min_free_bytes: int):
        if (not isinstance(root, Path) or not root.is_absolute()
                or not re.fullmatch(r'l1-minute-wal-[A-Za-z0-9_-]{1,64}', root.name)
                or not isinstance(session_id, str) or not session_id or len(session_id) > 128
                or type(generation) is not int or not 0 < generation < 2**63
                or not isinstance(symbols, tuple) or not symbols
                or any(not isinstance(s, str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', s) for s in symbols)
                or len(set(symbols)) != len(symbols)
                or not callable(getattr(fence, 'hold', None))
                or getattr(loss_sink, 'durable', False) is not True
                or not callable(getattr(loss_sink, 'record', None))
                or not callable(getattr(loss_sink, 'id_for', None))
                or not callable(getattr(loss_sink, 'mark_applied', None))
                or type(max_items) is not int or not 1 <= max_items <= 1_000_000
                or type(max_payload_bytes) is not int or max_payload_bytes <= 0
                or type(max_disk_bytes) is not int or max_disk_bytes < 8 * 1024 * 1024
                or max_payload_bytes > max_disk_bytes // 2 - 1024 * 1024
                or type(min_free_bytes) is not int or min_free_bytes < 0):
            raise MinuteWalError('invalid WAL configuration')
        if root.is_symlink() or any(parent.is_symlink() for parent in root.parents):
            raise MinuteWalError('WAL ownership path contains a symlink')
        sink_root = getattr(loss_sink, 'storage_root', None)
        sink_identity = getattr(loss_sink, 'source_identity', None)
        if sink_identity is not None and sink_identity != (session_id, generation):
            raise MinuteWalError('WAL and exception source identity mismatch')
        if isinstance(sink_root, Path):
            wal_path, loss_path = root.resolve(), sink_root.resolve()
            if wal_path == loss_path or wal_path in loss_path.parents or loss_path in wal_path.parents:
                raise MinuteWalError('WAL and exception storage must be separate')
        self._root, self._session, self._generation = root, session_id, generation
        self.source_identity = (session_id, generation)
        self._symbols = frozenset(symbols)
        self._fence, self._loss_sink = fence, loss_sink
        self._max_items, self._max_payload_bytes = max_items, max_payload_bytes
        self._max_disk_bytes, self._min_free_bytes = max_disk_bytes, min_free_bytes
        self._reserve_bytes = max_disk_bytes // 2 + 1024 * 1024
        self._closed = False
        self._batch_active = False
        self._batch_usage=None
        self._operation_metrics = {}
        self._projection_cache = {}
        self._projection_bytes = 0
        with fence.hold():
            root.mkdir(mode=0o700, parents=True, exist_ok=True)
            info = root.stat()
            if (not stat.S_ISDIR(info.st_mode) or (os.name == 'posix' and
                    (info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) & 0o077))):
                raise MinuteWalError('private WAL ownership directory required')
            marker = root / 'ownership.json'
            allowed = {'ownership.json', 'l1-minute.sqlite3', 'l1-minute.sqlite3-journal'}
            if any(item.name not in allowed or item.is_symlink() for item in root.iterdir()):
                raise MinuteWalError('WAL ownership directory contains unrelated objects')
            expected = {'schema': 'l1-minute-wal.v4', 'session_id': session_id,
                        'generation': generation, 'symbols': sorted(symbols)}
            if marker.exists():
                try:
                    if json.loads(marker.read_text(encoding='utf8')) != expected:
                        raise MinuteWalError('WAL ownership marker mismatch')
                except (OSError, ValueError) as exc:
                    raise MinuteWalError('invalid WAL ownership marker') from exc
            else:
                if any(root.iterdir()):
                    raise MinuteWalError('WAL ownership marker missing')
                with marker.open('x', encoding='utf8') as handle:
                    json.dump(expected, handle, sort_keys=True, separators=(',', ':'))
                    handle.flush()
                    os.fsync(handle.fileno())
                _sync_directory(root)
            self._check_disk()
            self._db = sqlite3.connect(root / 'l1-minute.sqlite3', timeout=0.1, isolation_level=None)
            try:
                if self._db.execute('PRAGMA journal_mode=DELETE').fetchone()[0].lower() != 'delete':
                    raise MinuteWalError('unsupported SQLite journal mode')
                self._db.execute('PRAGMA synchronous=FULL')
                self._db.execute('PRAGMA temp_store=MEMORY')
                page_size = int(self._db.execute('PRAGMA page_size').fetchone()[0])
                pages = max(1, (max_disk_bytes // 2 - 1024 * 1024) // page_size)
                effective_pages = int(self._db.execute(f'PRAGMA max_page_count={pages}').fetchone()[0])
                if effective_pages > pages:
                    raise MinuteWalError('existing WAL exceeds its configured page budget')
                self._db.executescript('''
                    BEGIN IMMEDIATE;
                    CREATE TABLE IF NOT EXISTS state (id INTEGER PRIMARY KEY CHECK(id=1), watermark INTEGER);
                    INSERT OR IGNORE INTO state(id, watermark) VALUES(1, NULL);
                    CREATE TABLE IF NOT EXISTS facts (
                      symbol TEXT NOT NULL, generation INTEGER NOT NULL, sequence INTEGER NOT NULL,
                      source_time_ns INTEGER NOT NULL, minute INTEGER NOT NULL, payload BLOB NOT NULL,
                      PRIMARY KEY(symbol, sequence));
                    CREATE INDEX IF NOT EXISTS facts_by_minute ON facts(minute, source_time_ns, sequence);
                    CREATE TABLE IF NOT EXISTS commits (
                      symbol TEXT NOT NULL, minute INTEGER NOT NULL, last_sequence INTEGER NOT NULL,
                      input_sha256 TEXT NOT NULL, bar_sha256 TEXT NOT NULL,
                      PRIMARY KEY(symbol, minute));
                    CREATE TABLE IF NOT EXISTS loss_receipts (incident_id TEXT PRIMARY KEY);
                    CREATE TABLE IF NOT EXISTS auction_checkpoint (
                      symbol TEXT PRIMARY KEY, last_sequence INTEGER NOT NULL,
                      payload TEXT NOT NULL, payload_sha256 TEXT NOT NULL);
                    CREATE TABLE IF NOT EXISTS auction_consumed (
                      symbol TEXT NOT NULL, sequence INTEGER NOT NULL, payload_sha256 TEXT NOT NULL,
                      PRIMARY KEY(symbol,sequence));
                    COMMIT;
                ''')
                if self._db.execute('PRAGMA quick_check(1)').fetchone()[0] != 'ok':
                    raise MinuteWalError('WAL database integrity check failed')
                count, used = self._db.execute('SELECT count(), COALESCE(sum(length(payload)),0) FROM facts').fetchone()
                if count > self._max_items or used > self._max_payload_bytes:
                    raise MinuteWalError('existing WAL exceeds configured data budget')
                watermark = self._db.execute('SELECT watermark FROM state WHERE id=1').fetchone()[0]
                for symbol, gen, seq, source_time, minute, payload in self._db.execute(
                        'SELECT symbol,generation,sequence,source_time_ns,minute,payload FROM facts'):
                    raw = decode_buffered_l1(L1Fact(symbol, gen, seq, source_time, payload))
                    if (symbol not in self._symbols or gen != self._generation
                            or raw.source_session_id != self._session or _fact_minute(source_time) != minute
                            or watermark is None or minute not in (watermark - 1, watermark)):
                        raise MinuteWalError('existing WAL fact identity or watermark invalid')
                _sync_directory(root)
                self._reconcile_unlocked()
            except Exception:
                self._db.close()
                raise

    @contextmanager
    def _measure(self, name):
        started = time.monotonic_ns()
        try:
            yield
        finally:
            elapsed = time.monotonic_ns() - started
            item = self._operation_metrics.setdefault(name, dict(count=0, total_ns=0, max_ns=0))
            item['count'] += 1
            item['total_ns'] += elapsed
            item['max_ns'] = max(item['max_ns'], elapsed)

    def operation_metrics(self):
        return {name: dict(value) for name, value in self._operation_metrics.items()}

    def projection_cache_metrics(self):
        return dict(items=len(self._projection_cache), bytes=self._projection_bytes,
                    max_items=10000, max_bytes=4 * 1024 * 1024)

    def _check_disk(self):
        with self._measure('disk_check'):
            self._check_disk_unmeasured()

    def _check_disk_unmeasured(self):
        if shutil.disk_usage(self._root).free < self._min_free_bytes + self._reserve_bytes:
            raise MinuteWalError('WAL free-disk reserve unavailable')
        total = 0
        for item in self._root.iterdir():
            if item.is_file():
                info = item.stat()
                total += max(info.st_size, getattr(info, 'st_blocks', 0) * 512)
        if total > self._max_disk_bytes:
            raise MinuteWalError('WAL disk budget exceeded')

    @contextmanager
    def _transaction(self):
        if self._closed:
            raise MinuteWalError('WAL is closed')
        if self._batch_active:
            yield
            return
        with self._fence.hold():
            self._check_disk()
            self._db.execute('BEGIN IMMEDIATE')
            try:
                yield
                with self._measure('write_commit'):
                    self._db.execute('COMMIT')
                self._reconcile_unlocked()
            except Exception:
                if self._db.in_transaction:
                    self._db.execute('ROLLBACK')
                raise

    @contextmanager
    def _read_transaction(self):
        if self._closed:
            raise MinuteWalError('WAL is closed')
        with self._fence.hold(), self._measure('read_snapshot'):
            self._db.execute('BEGIN')
            try:
                yield
                self._db.execute('COMMIT')
            except Exception:
                if self._db.in_transaction:
                    self._db.execute('ROLLBACK')
                raise

    def maintain(self):
        """Disk/loss-receipt maintenance belongs to writes/explicit maintenance."""
        with self._fence.hold():
            self._check_disk()
            self._reconcile_unlocked()

    def _record_losses(self, rows, reason):
        grouped = {}
        for symbol, minute, sequence in rows:
            if reason in {'WINDOW_EXPIRED', 'CAPACITY_EVICTION'} and self._auction_consumed(symbol, sequence):
                continue
            grouped.setdefault((symbol, minute), []).append(sequence)
        for (symbol, minute), sequences in grouped.items():
            loss = WalLoss(symbol, minute, min(sequences), max(sequences), len(sequences), reason)
            try:
                incident_id = self._loss_sink.id_for(loss)
                if not isinstance(incident_id, str) or not re.fullmatch(r'[0-9a-f]{64}', incident_id):
                    raise MinuteWalError('invalid loss incident identity')
                count = self._db.execute('SELECT count() FROM loss_receipts').fetchone()[0]
                if count >= 1000:
                    raise MinuteWalError('loss confirmation capacity exhausted')
                accepted = self._loss_sink.record(loss)
            except Exception as exc:
                raise MinuteWalError('loss evidence could not be persisted') from exc
            if accepted is not True:
                raise MinuteWalError('loss evidence could not be persisted')
            self._db.execute('INSERT OR IGNORE INTO loss_receipts VALUES(?)', (incident_id,))

    def _auction_consumed(self, symbol, sequence):
        ack = self._db.execute('SELECT payload_sha256 FROM auction_consumed WHERE symbol=? AND sequence=?',
                               (symbol, sequence)).fetchone()
        if ack is None:
            return False
        item = self._db.execute('SELECT source_time_ns,payload FROM facts WHERE symbol=? AND sequence=?',
                                (symbol, sequence)).fetchone()
        builder, document = self._load_auction_unlocked(symbol)
        if (item is None or sha256(item[1]).hexdigest() != ack[0] or builder is None
                or document['last'] is None or document['last']['sequence'] < sequence
                or not builder.start_ns <= item[0] < builder.end_ns):
            raise MinuteWalError('auction consumption receipt mismatch')
        return True

    def _reconcile_unlocked(self):
        receipts = self._db.execute('SELECT incident_id FROM loss_receipts ORDER BY incident_id LIMIT 1001').fetchall()
        if len(receipts) > 1000:
            raise MinuteWalError('loss confirmation capacity exceeded')
        for (incident_id,) in receipts:
            try:
                if self._loss_sink.mark_applied(incident_id) is not True:
                    raise MinuteWalError('loss confirmation pending')
            except Exception as exc:
                raise MinuteWalError('loss confirmation pending') from exc
            self._db.execute('BEGIN IMMEDIATE')
            try:
                self._db.execute('DELETE FROM loss_receipts WHERE incident_id=?', (incident_id,))
                self._db.execute('COMMIT')
            except Exception:
                if self._db.in_transaction:
                    self._db.execute('ROLLBACK')
                raise

    def advance(self, minute: int) -> None:
        if type(minute) is not int or minute <= 0:
            raise MinuteWalError('invalid watermark')
        with self._transaction():
            watermark = self._db.execute('SELECT watermark FROM state WHERE id=1').fetchone()[0]
            if watermark is not None and minute < watermark:
                raise MinuteWalError('watermark regression')
            old = self._db.execute('''SELECT f.symbol, f.minute, f.sequence FROM facts f
                LEFT JOIN commits c ON c.symbol=f.symbol AND c.minute=f.minute
                WHERE f.minute < ? AND (c.last_sequence IS NULL OR c.last_sequence <
                  (SELECT max(x.sequence) FROM facts x WHERE x.symbol=f.symbol AND x.minute=f.minute))
                ORDER BY f.minute, f.source_time_ns, f.sequence''', (minute - 1,)).fetchall()
            self._record_losses(old, 'WINDOW_EXPIRED')
            self._db.execute('DELETE FROM auction_consumed WHERE (symbol,sequence) IN (SELECT symbol,sequence FROM facts WHERE minute < ?)', (minute - 1,))
            self._db.execute('DELETE FROM facts WHERE minute < ?', (minute - 1,))
            self._db.execute('DELETE FROM commits WHERE minute < ?', (minute - 1,))
            self._db.execute('UPDATE state SET watermark=? WHERE id=1', (minute,))
        for key, (_, size, cached_minute) in tuple(self._projection_cache.items()):
            if cached_minute < minute - 1:
                self._projection_cache.pop(key)
                self._projection_bytes -= size

    def append(self, record: L1Fact) -> bool:
        with self._measure('append'):
            return self._append(record)

    def append_many(self, records):
        """Commit only an already-ready bounded FIFO group; never wait to fill.

        Each failing member rolls back to its savepoint. A good prefix is
        FULL-synchronous before a result or prefix receipt can escape.
        """
        if (not isinstance(records, tuple) or not 1 <= len(records) <= 16
                or any(not isinstance(record, L1Fact) for record in records)
                or sum(len(record.payload) for record in records) > 1024 * 1024):
            raise ValueError('WAL ready batch bounds')
        results, failure = [], None
        with self._measure('append_batch'), self._transaction():
            self._batch_active = True
            self._batch_usage=None
            try:
                for record in records:
                    previous_usage=None if self._batch_usage is None else tuple(self._batch_usage)
                    self._db.execute('SAVEPOINT ready_member')
                    try:
                        results.append(self.append(record))
                    except Exception as error:
                        self._db.execute('ROLLBACK TO ready_member')
                        self._batch_usage=previous_usage
                        failure = error
                    finally:
                        self._db.execute('RELEASE ready_member')
                    if failure is not None:
                        break
            finally:
                self._batch_active = False
                self._batch_usage=None
        if failure is not None:
            raise MinuteWalBatchError(results) from failure
        return tuple(results)

    def append_after_advance(self,record,minute):
        """One FULL commit for the minute watermark and its first accepted fact.

        Loss receipts, expiry and the original schema remain atomic. A failed
        commit cannot expose a durable append result or a new watermark.
        """
        if self._batch_active:raise MinuteWalError('nested WAL ready group')
        with self._measure('advance_append'),self._transaction():
            self._batch_active=True;self._batch_usage=None
            try:
                self.advance(minute)
                accepted=self.append(record)
            finally:self._batch_active=False;self._batch_usage=None
        return accepted

    def _append(self, record: L1Fact) -> bool:
        raw = decode_buffered_l1(record)
        if (raw.symbol not in self._symbols or raw.source_session_id != self._session or raw.source_generation != self._generation
                or record.generation != self._generation or record.source_time_ns >= 2**63
                or record.sequence >= 2**63):
            raise MinuteWalError('WAL source identity mismatch')
        size = len(record.payload)
        minute = _fact_minute(record.source_time_ns)
        with self._transaction():
            watermark = self._db.execute('SELECT watermark FROM state WHERE id=1').fetchone()[0]
            if watermark is None or minute not in (watermark - 1, watermark):
                raise MinuteWalError('fact outside the two-minute watermark')
            existing = self._db.execute('SELECT generation, source_time_ns, payload FROM facts WHERE symbol=? AND sequence=?',
                                        (record.symbol, record.sequence)).fetchone()
            if existing is not None:
                if existing != (record.generation, record.source_time_ns, record.payload):
                    raise MinuteWalError('conflicting WAL fact identity')
                return False
            auction, document = self._load_auction_unlocked(record.symbol)
            if (auction is not None and document['last'] is not None
                    and auction.start_ns <= record.source_time_ns < auction.end_ns
                    and record.sequence <= document['last']['sequence']):
                self._record_losses([(record.symbol, minute, record.sequence)], 'LATE_AUCTION_SEQUENCE')
                auction.mark_gap()
                self._save_auction_unlocked(auction)
            else:
                if self._batch_active and self._batch_usage is not None:count,used=self._batch_usage
                else:
                    count, used = self._db.execute('SELECT count(), COALESCE(sum(length(payload)), 0) FROM facts').fetchone()
                    if self._batch_active:self._batch_usage=(count,used)
                candidates = []
                if count + 1 > self._max_items or used + size > self._max_payload_bytes:
                    candidates = self._db.execute('SELECT symbol, minute, sequence, source_time_ns, length(payload) FROM facts ORDER BY minute, source_time_ns, sequence').fetchall()
                evicted = []
                while count + 1 > self._max_items or used + size > self._max_payload_bytes:
                    if not candidates or (minute, record.source_time_ns, record.sequence) < (candidates[0][1], candidates[0][3], candidates[0][2]):
                        self._record_losses([(record.symbol, minute, record.sequence)], 'CAPACITY_REJECTED')
                        return False
                    symbol, old_minute, seq, _, old_size = candidates.pop(0)
                    evicted.append((symbol, old_minute, seq))
                    count -= 1
                    used -= old_size
                self._record_losses(evicted, 'CAPACITY_EVICTION')
                for symbol, old_minute, seq in evicted:
                    self._db.execute('DELETE FROM auction_consumed WHERE symbol=? AND sequence=?', (symbol, seq))
                    self._db.execute('DELETE FROM facts WHERE symbol=? AND sequence=?', (symbol, seq))
                    self._db.execute('DELETE FROM commits WHERE symbol=? AND minute=?', (symbol, old_minute))
                self._db.execute('DELETE FROM commits WHERE symbol=? AND minute=?', (record.symbol, minute))
                self._db.execute('INSERT INTO facts VALUES(?,?,?,?,?,?)',
                    (record.symbol, record.generation, record.sequence, record.source_time_ns, minute, record.payload))
                if self._batch_active:self._batch_usage=(count+1,used+size)
                return True
        raise MinuteWalError('late auction sequence recorded; correction required')

    def _snapshot(self, symbol: str, minute: int, *, projected=None,unit_contract='UNVERIFIED'):
        rows = self._db.execute('SELECT symbol,generation,sequence,source_time_ns,payload FROM facts WHERE symbol=? AND minute=? ORDER BY source_time_ns,sequence',
                                (symbol, minute)).fetchall()
        result = tuple(L1Fact(*row) for row in rows)
        digest = sha256()
        for record in result:
            key = (record.symbol, record.generation, record.sequence, record.source_time_ns,
                   sha256(record.payload).digest(),unit_contract)
            cached = self._projection_cache.get(key)
            if cached is None:
                raw = (decode_buffered_l1(record) if unit_contract=='UNVERIFIED'
                       else decode_buffered_l1(record,unit_contract=unit_contract))
                if (raw.source_session_id, raw.source_generation) != (self._session, self._generation):
                    raise MinuteWalError('WAL recovered source identity mismatch')
                if projected is not None:
                    from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
                    with self._measure('minute_projection'):
                        fact = (project_l1_snapshot(raw) if unit_contract=='UNVERIFIED'
                                else project_l1_snapshot(raw,unit_contract=unit_contract)).fact
                    size = len(record.payload) + 256
                    if (len(self._projection_cache) < 10000
                            and self._projection_bytes + size <= 4 * 1024 * 1024):
                        self._projection_cache[key] = (fact, size, minute)
                        self._projection_bytes += size
                    projected.append(fact)
            elif projected is not None:
                projected.append(cached[0])
            digest.update(len(record.payload).to_bytes(8, 'big'))
            digest.update(record.payload)
        return result, digest.hexdigest()

    def snapshot(self, symbol: str, minute: int) -> tuple[tuple[L1Fact, ...], str]:
        with self._read_transaction():
            return self._snapshot(symbol, minute)

    def snapshot_projected(self, symbol: str, minute: int, *, unit_contract='UNVERIFIED'):
        facts = []
        with self._read_transaction():
            records, digest = self._snapshot(symbol, minute, projected=facts,unit_contract=unit_contract)
        return records, digest, tuple(facts)

    def facts(self, symbol: str, minute: int) -> tuple[L1Fact, ...]:
        return self.snapshot(symbol, minute)[0]

    def confirm_committed(self, symbol: str, minute: int, *, last_sequence: int,
                          input_sha256: str, bar_sha256: str) -> None:
        """Caller must first verify this exact input version is committed to CH."""
        if (not isinstance(input_sha256, str) or not re.fullmatch(r'[0-9a-f]{64}', input_sha256)
                or not isinstance(bar_sha256, str) or not re.fullmatch(r'[0-9a-f]{64}', bar_sha256)):
            raise MinuteWalError('invalid commit hashes')
        with self._transaction():
            items, actual_hash = self._snapshot(symbol, minute)
            if not items or max(item.sequence for item in items) != last_sequence or actual_hash != input_sha256:
                raise MinuteWalError('commit snapshot does not cover current WAL facts')
            self._db.execute('INSERT OR REPLACE INTO commits VALUES(?,?,?,?,?)',
                             (symbol, minute, last_sequence, input_sha256, bar_sha256))

    def _load_auction_unlocked(self, symbol):
        from realtime.intraday_quote_bars.opening_auction import OpeningAuction
        row = self._db.execute('SELECT last_sequence,payload,payload_sha256 FROM auction_checkpoint WHERE symbol=?', (symbol,)).fetchone()
        if row is None:
            return None, None
        sequence, payload, digest = row
        if not isinstance(payload, str) or len(payload.encode()) > 65_536 or sha256(payload.encode()).hexdigest() != digest:
            raise MinuteWalError('auction checkpoint checksum mismatch')
        try:
            document = json.loads(payload)
            builder = OpeningAuction.from_checkpoint(document)
        except (TypeError, ValueError) as exc:
            raise MinuteWalError('invalid auction checkpoint') from exc
        last = document['last']
        for name in ('zero_counter_anchor', 'latest_zero_counter'):
            anchor = document.get(name)
            if anchor is not None and anchor['source_session_id'] != self._session:
                raise MinuteWalError('auction zero-counter source session mismatch')
        if (builder.symbol != symbol or builder.generation != self._generation
                or sequence != (0 if last is None else last['sequence'])):
            raise MinuteWalError('auction checkpoint identity mismatch')
        return builder, document

    def save_auction_checkpoint(self, builder) -> None:
        with self._transaction():
            self._save_auction_unlocked(builder)

    def save_initial_auction_checkpoints(self, builders) -> None:
        """Persist the configured universe in bounded, durable startup batches."""
        builders = iter(builders)
        while batch := tuple(islice(builders, 128)):
            with self._transaction():
                for builder in batch:
                    self._save_auction_unlocked(builder)

    def _save_auction_unlocked(self, builder) -> None:
        from realtime.intraday_quote_bars.opening_auction import OpeningAuction
        if not isinstance(builder, OpeningAuction):
            raise MinuteWalError('invalid auction accumulator')
        document = builder.checkpoint()
        for name in ('zero_counter_anchor', 'latest_zero_counter'):
            anchor = document.get(name)
            if anchor is not None and anchor['source_session_id'] != self._session:
                raise MinuteWalError('auction zero-counter source session mismatch')
        # Re-validate the full summary before making it durable.
        validated = OpeningAuction.from_checkpoint(document)
        if validated.symbol not in self._symbols or validated.generation != self._generation:
            raise MinuteWalError('auction checkpoint source identity mismatch')
        payload = json.dumps(document, sort_keys=True, separators=(',', ':'), ensure_ascii=True)
        if len(payload.encode()) > 65_536:
            raise MinuteWalError('auction checkpoint exceeds its bound')
        digest = sha256(payload.encode()).hexdigest()
        sequence = 0 if document['last'] is None else document['last']['sequence']
        old_builder, previous = self._load_auction_unlocked(validated.symbol)
        if previous is not None:
            # Explicit migration of observed summaries; never reinterpret a
            # legacy auction or mutate the old policy's production WAL path.
            previous = old_builder.checkpoint()
            if previous['schema'] != document['schema']:
                raise MinuteWalError('auction checkpoint policy cannot change within an epoch')
            mutable_same_sequence = {'reasons'}
            if document['schema'] in ('l1-auction-observed-state.v1','l1-auction-observed-state.v2','l1-auction-observed-state.v3'):
                mutable_same_sequence.add('explicit_gap')
                mutable_same_sequence.add('zero_counter_anchor')
                mutable_same_sequence.add('latest_zero_counter')
                mutable_same_sequence.add('price_reference')
                if (any(previous[k] and not document[k] for k in
                        ('explicit_gap','sequence_gap','counter_inconsistent'))
                        or document['trade_count'] < previous['trade_count']
                        or previous['observed_zero'] is not None and previous['observed_zero'] != document['observed_zero']
                        or previous['trade_count'] and (validated._traded_high < old_builder._traded_high
                                                       or validated._traded_low > old_builder._traded_low)):
                    raise MinuteWalError('observed auction proof regression')
                anchor=previous.get('zero_counter_anchor')
                if anchor is not None and anchor!=document.get('zero_counter_anchor'):
                    raise MinuteWalError('auction zero-counter proof regression')
                latest=previous.get('latest_zero_counter')
                current=document.get('latest_zero_counter')
                if latest is not None and (current is None or current['sequence'] < latest['sequence']
                        or current['sequence'] == latest['sequence'] and current != latest):
                    raise MinuteWalError('auction latest zero-counter proof regression')
                reference=previous.get('price_reference')
                current_reference=document.get('price_reference')
                if reference is not None and (current_reference is None or
                        (current_reference['event_time_ns'],current_reference['sequence']) <
                        (reference['event_time_ns'],reference['sequence']) or
                        current_reference['sequence']==reference['sequence'] and current_reference!=reference):
                    raise MinuteWalError('auction price reference regression')
            old_seq = 0 if previous['last'] is None else previous['last']['sequence']
            immutable = ('symbol', 'generation', 'trading_date', 'start_ns', 'end_ns',
                         'unit_contract', 'baseline_volume', 'baseline_amount')
            if (any(previous[name] != document[name] for name in immutable)
                    or sequence < old_seq or not set(previous['reasons']).issubset(document['reasons'])
                    or (sequence == old_seq and any(previous[name] != document[name]
                                                   for name in document if name not in mutable_same_sequence))
                    or (sequence > old_seq and document['event_count'] <= previous['event_count'])
                    or (old_seq > 0 and (previous['first'] != document['first']
                        or validated._high < old_builder._high or validated._low > old_builder._low))):
                raise MinuteWalError('auction checkpoint regression or conflict')
        self._db.execute('INSERT OR REPLACE INTO auction_checkpoint VALUES(?,?,?,?)',
                         (validated.symbol, sequence, payload, digest))

    def fold_auction_facts(self, symbol: str) -> int:
        """Fold retained facts and checkpoint atomically, on a persistence worker.

        The initial checkpoint and coverage flags remain the caller's
        responsibility. Per-fact consumption hashes commit in the same
        transaction; only those facts may expire without a loss incident.
        """
        from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
        if symbol not in self._symbols:
            raise MinuteWalError('auction symbol not configured')
        with self._transaction():
            builder, document = self._load_auction_unlocked(symbol)
            if builder is None:
                raise MinuteWalError('auction checkpoint is not initialized')
            last_sequence = 0 if document['last'] is None else document['last']['sequence']
            rows = self._db.execute('''SELECT symbol,generation,sequence,source_time_ns,payload FROM facts
                WHERE symbol=? AND sequence>? AND source_time_ns>=? AND source_time_ns<?
                ORDER BY sequence LIMIT ?''',
                (symbol, last_sequence, builder.start_ns, builder.end_ns, self._max_items + 1)).fetchall()
            if len(rows) > self._max_items:
                raise MinuteWalError('auction replay exceeds item budget')
            for row in rows:
                raw = decode_buffered_l1(L1Fact(*row))
                from realtime.intraday_quote_bars.qmt_l1_units import QMT_L1_PRECISE_UNITS
                projection=QMT_L1_PRECISE_UNITS if builder.unit_contract==QMT_L1_PRECISE_UNITS else 'UNVERIFIED'
                builder.accept(project_l1_snapshot(raw,unit_contract=projection).fact)
            if rows:
                self._save_auction_unlocked(builder)
                for row in rows:
                    self._db.execute('INSERT OR REPLACE INTO auction_consumed VALUES(?,?,?)',
                                     (symbol, row[2], sha256(row[4]).hexdigest()))
            return len(rows)

    def load_auction_checkpoint(self, symbol: str):
        if symbol not in self._symbols:
            raise MinuteWalError('auction symbol not configured')
        with self._read_transaction():
            return self._load_auction_unlocked(symbol)[0]

    def close(self) -> None:
        if not self._closed:
            with self._fence.hold():
                self._db.close()
                self._projection_cache.clear()
                self._projection_bytes = 0
                self._closed = True
