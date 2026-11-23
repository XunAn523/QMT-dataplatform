"""Bounded, readback-confirmed L1 history; decisions never wait for ClickHouse.

Only the isolated fetch worker invokes read_versions. A cold/missing cache
suppresses that window once; completing a fetch cannot trigger a publication.
"""
from dataclasses import replace
from threading import Lock
import time

from realtime.intraday_quote_bars.l1_committed_history import CommittedHistory, HistoryUnavailable, history_labels
from realtime.intraday_quote_bars.l1_minute_commit import make_minute_row
from realtime.intraday_quote_bars.rollup import MINUTE_NS
from realtime.split_runtime.infra import AsyncLatestIO, encode


class CachedCommittedHistory:
    def __init__(self, backend, *, session_id, max_rows=16384, max_bytes=16 * 1024 * 1024):
        if max_rows < 1 or max_bytes < 1024:
            raise ValueError('invalid history budgets')
        self.backend, self.session = backend, session_id
        self._lock = Lock()
        self._rows, self._versions, self._dirty, self._requests = {}, {}, {}, {}
        self._bytes, self._max_rows, self._max_bytes = 0, max_rows, max_bytes
        self._completed = self._failed = 0
        self._oldest = 0
        self._conflicts = set()
        self._fetch_states = {}
        self._io = AsyncLatestIO(self._fetch, max_items=128, max_bytes=1024 * 1024)

    def _key(self, bar):
        return bar.trading_date, bar.symbol, bar.generation, bar.label_ns

    def _put(self, key, row):
        old = self._rows.get(key)
        if old and old['revision'] == row['revision'] and old['content_sha256'] != row['content_sha256']:
            self._conflicts.add(key)
            raise HistoryUnavailable('committed cache conflict', code='HISTORY_CONFLICT')
        if old and old['revision'] > row['revision']:
            return
        size = self._bytes - (len(encode(old)) if old else 0) + len(encode(row))
        if (old is None and len(self._rows) >= self._max_rows) or size > self._max_bytes:
            raise HistoryUnavailable('history cache budget', code='HISTORY_CACHE_BUDGET')
        self._rows[key], self._bytes = row, size

    def invalidate(self, bar):
        key = self._key(bar)
        with self._lock:
            if key not in self._versions and len(self._versions) >= self._max_rows:
                raise HistoryUnavailable('history version budget', code='HISTORY_CACHE_BUDGET')
            self._versions[key] = self._versions.get(key, 0) + 1
            self._dirty[key] = bar.revision

    def confirm(self, bar, *, session_id, written_at):
        if session_id != self.session:
            raise HistoryUnavailable('cache session mismatch', code='HISTORY_IDENTITY_MISMATCH')
        row = make_minute_row(replace(bar, committed=False), session_id=session_id, written_at_utc_ns=written_at)
        with self._lock:
            key = self._key(bar)
            if key[-1] < self._oldest:
                return
            self._put(key, row)
            if self._dirty.get(key, 0) <= bar.revision:
                self._dirty.pop(key, None)

    def prepare(self, *, period, current, through_ns=None):
        with self._lock:
            self._prune(current.label_ns - 121 * MINUTE_NS)
        labels = history_labels(period, current)
        key = dict(trading_date=current.trading_date, symbol=current.symbol,
                   source_session_id=self.session, generation=current.generation)
        # Drain bounded completion slots even if callers only use prepare.
        self._io.results()
        if current.quality != 'COMPLETE' or current.unit_contract.strip().upper() == 'UNVERIFIED':
            return False
        with self._lock:
            missing = tuple(label for label in labels if (through_ns is None or label <= through_ns)
                and (current.trading_date, current.symbol, current.generation, label) not in self._rows
                and (current.trading_date, current.symbol, current.generation, label) not in self._dirty)
            if not missing:
                return True
            identity = str((current.symbol, current.generation, current.label_ns, period))
            now = time.monotonic_ns()
            if now - self._requests.get(identity, -5_000_000_000) < 5_000_000_000:
                return False
            if len(self._requests) >= 128 and identity not in self._requests:
                self._requests.pop(next(iter(self._requests)))
            versions = [self._versions.get((current.trading_date, current.symbol, current.generation, label), 0)
                        for label in missing]
            accepted = self._io.offer(identity, dict(key=key, labels=missing, versions=versions))
            if accepted:
                self._requests[identity] = now
                for label in missing:
                    self._fetch_states[(current.trading_date, current.symbol, current.generation, label)] = 'HISTORY_CACHE_NOT_READY'
            return accepted

    def _fetch(self, _, task):
        key, labels = task['key'], tuple(task['labels'])
        try:
            rows = self.backend.read_versions(key, labels)
            if not isinstance(rows, (list, tuple)) or len(rows) > len(labels) * 3:
                raise HistoryUnavailable('unbounded history response')
            # The CH backend verifies exact hashes and types; also reject all
            # unexpected identities and same-revision conflicting responses.
            selected = {}
            for row in rows:
                if (not isinstance(row, dict) or any(row.get(k) != v for k, v in key.items())
                        or row.get('period_minutes') != 1 or row.get('label_ns') not in labels
                        or type(row.get('revision')) is not int or row['revision'] <= 0):
                    raise HistoryUnavailable('invalid history response')
                label = row['label_ns']
                old = selected.get(label)
                if old and old['revision'] == row['revision'] and old['content_sha256'] != row['content_sha256']:
                    raise HistoryUnavailable('history response conflict', code='HISTORY_CONFLICT')
                if old is None or old['revision'] < row['revision']:
                    selected[label] = row
            from realtime.split_runtime.storage import unpack_bar
            from realtime.intraday_quote_bars.rollup import MinuteBar
            for row in selected.values():
                values = {field: row[field] for field in MinuteBar.__dataclass_fields__ if field != 'committed'}
                canonical = make_minute_row(unpack_bar(dict(values, committed=False)),
                    session_id=self.session, written_at_utc_ns=1)
                if canonical['content_sha256'] != row['content_sha256']:
                    raise HistoryUnavailable('history content hash mismatch', code='HISTORY_HASH_INVALID')
            with self._lock:
                for label, version in zip(labels, task['versions']):
                    cache_key = key['trading_date'], key['symbol'], key['generation'], label
                    if (label >= self._oldest and cache_key not in self._dirty and self._versions.get(cache_key, 0) == version
                            and label in selected):
                        self._put(cache_key, selected[label])
                    if label >= self._oldest:
                        self._fetch_states[cache_key] = 'HISTORY_MISSING_COMMITTED_MINUTE' if label not in selected else 'CONFIRMED'
                self._completed += 1
            return 'CONFIRMED'
        except Exception as error:
            with self._lock:
                self._failed += 1
                for label in labels:
                    cache_key = key['trading_date'], key['symbol'], key['generation'], label
                    if label >= self._oldest:
                        self._fetch_states[cache_key] = getattr(error, 'code', 'HISTORY_READ_FAILED')
            return 'UNCERTAIN'

    def __call__(self, *, period, current):
        labels = history_labels(period, current)
        with self._lock:
            keys = [(current.trading_date, current.symbol, current.generation, label) for label in labels]
            if any(key in self._conflicts for key in keys):
                raise HistoryUnavailable('history conflict retained', code='HISTORY_CONFLICT')
            if any(key in self._dirty for key in keys):
                raise HistoryUnavailable('history write pending', code='HISTORY_WRITE_PENDING')
            for key in keys:
                if key not in self._rows:
                    code = self._fetch_states.get(key, 'HISTORY_CACHE_NOT_READY')
                    raise HistoryUnavailable('committed history unavailable: ' + code, code=code)
            rows = tuple(self._rows[key] for key in keys if key in self._rows)
        class MemoryRows:
            def read_versions(self, key, wanted): return rows
        return CommittedHistory(MemoryRows(), session_id=self.session)(period=period, current=current)

    def _prune(self, oldest):
        self._oldest = max(self._oldest, oldest)
        for key in tuple(set(self._rows) | set(self._versions) | set(self._fetch_states)):
            if key[-1] < oldest:
                row = self._rows.pop(key, None)
                self._bytes -= len(encode(row)) if row else 0
                self._versions.pop(key, None)
                self._dirty.pop(key, None)
                self._conflicts.discard(key)
                self._fetch_states.pop(key, None)

    def metrics(self):
        with self._lock:
            return dict(rows=len(self._rows), bytes=self._bytes, dirty=len(self._dirty),
                        fetch_completed=self._completed, fetch_failed=self._failed,
                        fetch_work=self._io.timing_metrics())

    def failure_evidence(self, *, period, current):
        """Capture bounded child causes before the intraday cache is pruned.

        This diagnostic never fetches data, retries a decision or publishes.
        A missing cache entry alone is not proof that ClickHouse lacks a row.
        """
        labels = history_labels(period, current)
        problems = []
        with self._lock:
            for label in labels:
                key = current.trading_date, current.symbol, current.generation, label
                row = self._rows.get(key)
                if key in self._conflicts: reason = 'HISTORY_CONFLICT'
                elif key in self._dirty: reason = 'HISTORY_WRITE_PENDING'
                elif row is None: reason = self._fetch_states.get(key, 'HISTORY_CACHE_NOT_READY')
                elif row['quality'] != 'COMPLETE': reason = 'HISTORY_PARTIAL'
                elif row['unit_contract'] != current.unit_contract: reason = 'HISTORY_UNIT_MISMATCH'
                else: continue
                problems.append(dict(label_ns=label, reason=reason,
                    revision=None if row is None else row['revision'],
                    content_sha256=None if row is None else row['content_sha256']))
        return dict(scope='LOCAL_COMMITTED_HISTORY_CACHE_AT_DECISION', period_minutes=period,
                    source_session_id=self.session, generation=current.generation,
                    expected_children=len(labels), unusable_children=problems)

    def close(self):
        self._io.close()

    def clear_closed(self):
        self.close()
        with self._lock:
            self._rows.clear()
            self._dirty.clear()
            self._versions.clear()
            self._conflicts.clear()
            self._fetch_states.clear()
            self._requests.clear()
            self._bytes = 0
