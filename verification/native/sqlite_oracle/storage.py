"""Dedicated realtime ClickHouse operations; no historical table access."""
from dataclasses import asdict
from datetime import date
from decimal import Decimal
from hashlib import sha256
import json
import sqlite3
import time
from uuid import uuid4

from realtime.intraday_quote_bars.clickhouse_minute_backend import ClickHouseMinuteBackend
from realtime.intraday_quote_bars.clickhouse_schema import database_statements
from realtime.intraday_quote_bars.l1_minute_commit import MinuteCommitter
from realtime.intraday_quote_bars.rollup import MinuteBar
from realtime.split_runtime.infra import encode


class SplitClickHouseBackend(ClickHouseMinuteBackend):
    RESPONSE_LIMIT = 262_144

    def __init__(self, *, execution_seconds=1, **options):
        if type(execution_seconds) is not int or not 1 <= execution_seconds <= 10:
            raise ValueError('invalid bounded ClickHouse execution limit')
        self.execution_seconds = execution_seconds
        super().__init__(**options)

    def _query(self, sql, parameters=None):
        bounded = dict(parameters or {})
        bounded.update(max_execution_time=str(self.execution_seconds), queue_max_wait_ms='1000', async_insert='0',
                       wait_end_of_query='1', query_id='split-' + uuid4().hex)
        return super()._query(sql, bounded)


def pack_bar(bar):
    result = asdict(bar)
    for name in ('open', 'high', 'low', 'close', 'volume', 'amount'):
        result[name] = None if result[name] is None else str(result[name])
    return result


def unpack_bar(value):
    value = dict(value)
    for name in ('open', 'high', 'low', 'close', 'volume', 'amount'):
        value[name] = None if value[name] is None else Decimal(value[name])
    return MinuteBar(**value)


class RealtimeStorage:
    def __init__(self, backend: ClickHouseMinuteBackend, fence, *, clock=None):
        self.backend, self.fence = backend, fence
        self.writer = MinuteCommitter(backend, fence=fence)
        self.clock = clock if clock is not None else lambda: time.time_ns()
        self.exception_diagnostics=False

    def provision(self):
        database, tables = database_statements(self.backend._database)
        with self.fence.hold():
            self.backend._query(database.replace('CREATE DATABASE ', 'CREATE DATABASE IF NOT EXISTS ', 1))
            for table in tables:
                self.backend._query(table.replace('CREATE TABLE ', 'CREATE TABLE IF NOT EXISTS ', 1))
                name = table.split()[2].split('.')[-1]
                content = table.split('(', 1)[1].split(') ENGINE', 1)[0]
                expected = []
                for line in content.splitlines():
                    line = line.strip().rstrip(',')
                    if line:
                        column, kind = line.split(None, 1)
                        expected.append((column, kind.replace('Decimal256(18)', 'Decimal(76,18)').replace(' ', '')))
                observed = self.backend._query('SELECT name,type FROM system.columns '
                    'WHERE database={db:String} AND table={table:String} ORDER BY position FORMAT JSONEachRow',
                    {'param_db': self.backend._database, 'param_table': name})
                observed = [(row['name'], row['type'].replace(' ', ''))
                            for row in (json.loads(line) for line in observed.splitlines() if line)]
                if observed != expected:
                    raise RuntimeError('dedicated realtime table schema mismatch')

    def write(self, key, value):
        if key.startswith('bar:'):
            if self.clock() > value['expires_ns']:
                return 'EXPIRED'
            return self.writer.write(unpack_bar(value['bar']), session_id=value['session'],
                                     written_at_utc_ns=value['written_at'])
        if key.startswith('exception:'):
            row = value['row']
            table = value['lane'] + '_exceptions'
            if table not in {'l1_exceptions', 'l2_exceptions'}:
                raise ValueError('exception table not allowed')
            with self.fence.hold():
                self.backend._query(f'INSERT INTO {self.backend._database}.{table} FORMAT JSONEachRow\n' + encode(row).decode())
                result = self.backend._query(
                    f'SELECT DISTINCT * FROM {self.backend._database}.{table} WHERE incident_id={{id:String}} '
                    'AND content_sha256={hash:String} LIMIT 2 FORMAT JSONEachRow',
                    {'param_id': row['incident_id'], 'param_hash': row['content_sha256']})
            restored = [json.loads(line) for line in result.splitlines() if line]
            if not restored:
                return 'UNCERTAIN'
            for item in restored:
                for name in ('recorded_at_utc_ns', 'reviewed', 'reviewed_at_utc_ns'):
                    if isinstance(item[name], str):
                        item[name] = int(item[name])
                if item != row:
                    return 'CONFLICT'
            return 'CONFIRMED'
        raise ValueError('unknown persistence task')

    def clean_day(self, day, *, io_joined):
        if io_joined is not True or date.fromisoformat(day).isoformat() != day:
            raise ValueError('cleanup requires joined writers and exact date')
        with self.fence.hold():
            # Database was validated by ClickHouseMinuteBackend. No caller-provided table identifier.
            self.backend._query(f"ALTER TABLE {self.backend._database}.l1_bars DROP PARTITION '{day}'")
            remaining = self.backend._query(f'SELECT count() FROM {self.backend._database}.l1_bars '
                'WHERE trading_date={day:Date} FORMAT TabSeparated', {'param_day': day})
            if int(remaining.strip()) != 0:
                raise RuntimeError('cleanup has unconfirmed residual rows')

    def clear_preopen(self,now_ns,*,io_joined):
        from realtime.split_runtime.protocol import day_of,timestamp
        day=day_of(now_ns)
        if io_joined is not True or not timestamp(day,8,50)<=now_ns<timestamp(day,9,15):
            raise ValueError('joined writer and preopen window required')
        with self.fence.hold():
            self.backend._query(f'TRUNCATE TABLE {self.backend._database}.l1_bars')
            remaining=self.backend._query(f'SELECT count() FROM {self.backend._database}.l1_bars FORMAT TabSeparated')
            if int(remaining.strip())!=0:raise RuntimeError('preopen realtime bars remain')

    def write_exception_batch(self, lane, rows):
        if lane not in {'l1', 'l2'} or not 1 <= len(rows) <= 32:
            raise ValueError('bounded exact exception batch required')
        # New bounded rejection locators enlarge individual incident details.
        # Limit bytes as well as row count before exact SELECT read-back; the
        # backend's response cap remains unchanged.
        budget = min(getattr(self.backend, 'RESPONSE_LIMIT', 262144), 262144) // 2
        if budget < 4096:
            raise ValueError('exception response budget too small')
        batches, current, size = [], [], 0
        for row in rows:
            row_size = len(encode(row)) + 256
            if row_size > budget:
                raise ValueError('single exception row exceeds readback budget')
            if current and size + row_size > budget:
                batches.append(current)
                current, size = [], 0
            current.append(row)
            size += row_size
        if current:
            batches.append(current)
        for batch in batches:
            status = self._write_exception_chunk(lane, batch)
            if status != 'CONFIRMED':
                return status
        return 'CONFIRMED'

    def _write_exception_chunk(self, lane, rows):
        from realtime.split_runtime.io_evidence import stage_call
        def query(stage,sql,parameters=None):
            if self.exception_diagnostics:return stage_call(stage,self.backend._query,sql,parameters)
            return self.backend._query(sql,parameters)
        table = self.backend._database + '.' + lane + '_exceptions'
        terms, parameters = [], {}
        expected = {}
        for index, row in enumerate(rows):
            key = row['incident_id'], row['content_sha256']
            expected[key] = row
            terms.append('({i'+str(index)+':String},{h'+str(index)+':String})')
            parameters['param_i'+str(index)], parameters['param_h'+str(index)] = key
        with self.fence.hold():
            query('clickhouse_insert','INSERT INTO '+table+' FORMAT JSONEachRow\n'+'\n'.join(encode(row).decode() for row in rows))
            response = query('clickhouse_readback','SELECT DISTINCT * FROM '+table+
                ' WHERE (incident_id,content_sha256) IN ('+','.join(terms)+') LIMIT 64 FORMAT JSONEachRow', parameters)
        seen = set()
        for row in (json.loads(line) for line in response.splitlines() if line):
            for name in ('recorded_at_utc_ns', 'reviewed', 'reviewed_at_utc_ns'):
                if isinstance(row[name], str): row[name] = int(row[name])
            key = row['incident_id'], row['content_sha256']
            if expected.get(key) != row: return 'CONFLICT'
            seen.add(key)
        return 'CONFIRMED' if seen == set(expected) else 'UNCERTAIN'


class ExceptionLog:
    """Bounded retained exceptions, separate from normal per-session state."""
    def __init__(self, owner, *, max_bytes=64 * 1024 * 1024, aggregate=False):
        self.owner = owner
        # Keep pre-upgrade audit originals intact; new bounded aggregate records
        # use their own journal. Both remain available to exact-ID review.
        self.path = owner.root / (owner.lane + ('-exception-aggregates.sqlite3' if aggregate else '-exceptions.sqlite3'))
        if self.path.is_symlink():
            raise ValueError('exception symlink rejected')
        self.db = sqlite3.connect(self.path, isolation_level=None)
        self.db.execute('PRAGMA journal_mode=DELETE')
        self.db.execute('PRAGMA synchronous=FULL')
        pages = max_bytes // self.db.execute('PRAGMA page_size').fetchone()[0]
        self.db.execute(f'PRAGMA max_page_count={pages}')
        self.db.execute('CREATE TABLE IF NOT EXISTS incidents(id TEXT PRIMARY KEY, v BLOB, reviewed INTEGER DEFAULT 0, synced INTEGER DEFAULT 0)')
        self.db.execute('CREATE TABLE IF NOT EXISTS reviews(id TEXT, reviewer TEXT, action TEXT, at_ns INTEGER, content_sha256 TEXT)')
        if aggregate:
            self.db.execute('CREATE INDEX IF NOT EXISTS incidents_unsynced ON incidents(synced)')
        self.max_bytes = max_bytes

    def record(self, day, code, *, symbol='', details=None):
        self.owner.guard()
        body = encode(details or {}).decode()
        if len(body.encode()) > 65536:
            raise ValueError('exception details too large')
        row = dict(incident_id=uuid4().hex, trading_date=day, recorded_at_utc_ns=time.time_ns(),
                   incident_state='APPLIED', symbol=symbol, code=code, details=body,
                   reviewed=0, reviewer='', reviewed_at_utc_ns=None)
        row['content_sha256'] = sha256(encode(row)).hexdigest()
        self.db.execute('INSERT INTO incidents(id,v) VALUES(?,?)', (row['incident_id'], encode(row)))
        return row

    def record_aggregate(self, key, value, *, allow_covered=False):
        """Idempotently advance one cumulative cause bucket, never undo review."""
        self.owner.guard()
        aggregate = value['aggregate']
        row = dict(incident_id=sha256(key.encode()).hexdigest()[:32], trading_date=value['day'],
            recorded_at_utc_ns=aggregate['first_at_utc_ns'], incident_state='APPLIED', symbol=value['symbol'],
            code=value['code'], details=encode(aggregate).decode(), reviewed=0, reviewer='', reviewed_at_utc_ns=None)
        row['content_sha256'] = sha256(encode(row)).hexdigest()
        old = self.db.execute('SELECT v,reviewed FROM incidents WHERE id=?', (row['incident_id'],)).fetchone()
        if old and old[1]:
            raise RuntimeError('reviewed incident cannot be overwritten')
        if old:
            previous=json.loads(old[0]);before=json.loads(previous['details'])
            if before['occurrences']>aggregate['occurrences']:
                if (allow_covered and all(previous[k]==row[k] for k in ('trading_date','symbol','code'))
                        and before['first_at_utc_ns']==aggregate['first_at_utc_ns']
                        and before['first_details']==aggregate['first_details']
                        and before['last_at_utc_ns']>=aggregate['last_at_utc_ns']):
                    # A durable newer cumulative version contains this older
                    # occurrence prefix. It must still receive exact CH readback.
                    return previous
                raise RuntimeError('aggregate occurrence regression')
        self.db.execute('INSERT INTO incidents(id,v) VALUES(?,?) ON CONFLICT(id) DO UPDATE SET v=excluded.v,synced=0',
                        (row['incident_id'], encode(row)))
        return row

    def review(self, incident_id, reviewer):
        if not isinstance(reviewer, str) or not 1 <= len(reviewer.strip()) <= 128:
            raise ValueError('reviewer required')
        row = self.db.execute('SELECT v FROM incidents WHERE id=?', (incident_id,)).fetchone()
        if row is None:
            raise ValueError('unknown incident')
        value = json.loads(row[0])
        value.update(reviewed=1, reviewer=reviewer, reviewed_at_utc_ns=time.time_ns())
        value.pop('content_sha256')
        value['content_sha256'] = sha256(encode(value)).hexdigest()
        self.db.execute('BEGIN IMMEDIATE')
        try:
            self.db.execute('UPDATE incidents SET reviewed=1,synced=0,v=? WHERE id=?', (encode(value), incident_id))
            self.db.execute('INSERT INTO reviews VALUES(?,?,?,?,?)',
                (incident_id, reviewer, 'REVIEW', time.time_ns(), value['content_sha256']))
            self.db.execute('COMMIT')
        except Exception:
            self.db.execute('ROLLBACK')
            raise
        return value

    def clear_reviewed(self, incident_id):
        row = self.db.execute('SELECT v FROM incidents WHERE id=? AND reviewed=1', (incident_id,)).fetchone()
        if row is None:
            raise ValueError('review required before clearing exception')
        value = json.loads(row[0])
        self.db.execute('BEGIN IMMEDIATE')
        try:
            self.db.execute('INSERT INTO reviews VALUES(?,?,?,?,?)',
                (incident_id, value['reviewer'], 'CLEAR', time.time_ns(), value['content_sha256']))
            self.db.execute('DELETE FROM incidents WHERE id=? AND reviewed=1', (incident_id,))
            self.db.execute('COMMIT')
        except Exception:
            self.db.execute('ROLLBACK')
            raise

    def pending(self, limit=8):
        return [json.loads(row[0]) for row in self.db.execute('SELECT v FROM incidents WHERE synced=0 ORDER BY rowid LIMIT ?', (limit,))]

    def is_cleared(self, incident_id):
        if self.db.execute("SELECT 1 FROM reviews WHERE id=? AND action='CLEAR' LIMIT 1", (incident_id,)).fetchone() is not None:
            return True
        legacy = self.owner.root / (self.owner.lane + '-exceptions.sqlite3')
        if legacy != self.path and legacy.is_file() and not legacy.is_symlink():
            with sqlite3.connect(legacy.as_uri() + '?mode=ro', uri=True, timeout=.1) as connection:
                return connection.execute("SELECT 1 FROM reviews WHERE id=? AND action='CLEAR' LIMIT 1", (incident_id,)).fetchone() is not None
        return False

    def import_row(self, row):
        self.db.execute('INSERT OR IGNORE INTO incidents(id,v,reviewed) VALUES(?,?,?)',
                        (row['incident_id'], encode(row), row['reviewed']))

    def confirm(self, row):
        self.db.execute('UPDATE incidents SET synced=1 WHERE id=? AND v=?', (row['incident_id'], encode(row)))

    def close(self):
        self.db.close()
