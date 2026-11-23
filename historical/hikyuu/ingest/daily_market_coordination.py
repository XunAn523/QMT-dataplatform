"""Linux writer coordination and read-only target layout checks for daily data."""
from contextlib import contextmanager
from pathlib import Path
import re
import threading
import time

from historical.hikyuu.ingest.market_daily_schedule import PERIODS

TABLES = {table for table,_ in PERIODS}
LONG_TABLES = {'week_k','month_k','quarter_k','halfyear_k','year_k'}


class ParallelWriterScope:
    """Coordinator holds the legacy daily lock; threads serialize per table."""
    def __init__(self, daily_path, minute_path):
        self.daily_path = Path(daily_path)
        self.minute_path = Path(minute_path)
        self.locks = {table: threading.Lock() for table in TABLES}
        self.active = False
        self.local = threading.local()

    def reset_metrics(self):
        self.local.metrics = {}

    def metrics(self):
        return {table:{key:round(value,6) for key,value in values.items()}
                for table,values in getattr(self.local,'metrics',{}).items()}

    @contextmanager
    def hold(self):
        with writer_lock('day_k', self.daily_path, self.minute_path):
            self.active = True
            try:
                yield self
            finally:
                self.active = False

    @contextmanager
    def table_lock(self, table, daily_path, minute_path):
        started=time.monotonic()
        with self._table_lock(table,daily_path,minute_path):
            entered=time.monotonic()
            try:
                yield
            finally:
                if not hasattr(self.local,'metrics'): self.reset_metrics()
                totals=self.local.metrics.setdefault(table,dict(wait_seconds=0,hold_seconds=0))
                totals['wait_seconds']+=entered-started
                totals['hold_seconds']+=time.monotonic()-entered

    @contextmanager
    def _table_lock(self, table, daily_path, minute_path):
        if (not self.active or table not in TABLES or Path(daily_path) != self.daily_path
                or Path(minute_path) != self.minute_path):
            raise ValueError('Parallel writer scope is not held or paths differ')
        with self.locks[table]:
            if table == 'min_k':
                import fcntl
                if self.minute_path.is_symlink(): raise ValueError('Unexpected minute lock symlink')
                with self.minute_path.open('a+b') as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX)
                    try: yield
                    finally: fcntl.flock(lock, fcntl.LOCK_UN)
            else:
                yield
EXPECTED = [('market',{'String','FixedString(2)'}),('code',{'String','FixedString(6)'}),
            ('date',{'DateTime'}),('open',{'UInt32'}),('high',{'UInt32'}),('low',{'UInt32'}),
            ('close',{'UInt32'}),('amount',{'UInt64'}),('volume',{'UInt64'})]


def validate_layout(db):
    """Read target identities and field types without writing production data."""
    tables=db.rows("SELECT name,toString(uuid) AS uuid,engine,partition_key FROM system.tables WHERE database='hku_data'")
    columns=db.rows("SELECT `table`,name,type,position FROM system.columns WHERE database='hku_data' ORDER BY `table`,position")
    by_name={r['name']:r for r in tables if r['name'] in TABLES}
    if set(by_name) != TABLES: raise ValueError('Daily target table missing')
    for table in TABLES:
        item=by_name[table]
        if item['engine'] != 'MergeTree' or not re.fullmatch(r'[0-9a-fA-F-]{36}',item['uuid']):
            raise ValueError('Unexpected daily target identity: '+table)
        if table in LONG_TABLES and item.get('partition_key') != 'market':
            raise ValueError('Unexpected daily target partition: '+table)
        actual=[(r['name'],r['type']) for r in columns if r['table']==table]
        if len(actual) != len(EXPECTED) or any(name != expected_name or typ not in allowed
                for (name,typ),(expected_name,allowed) in zip(actual,EXPECTED)):
            raise ValueError('Unexpected daily target schema: '+table)
    return {table:by_name[table]['uuid'] for table in sorted(TABLES)}


@contextmanager
def writer_lock(table, daily_lock_path, historical_minute_lock_path):
    """Serialize daily writes and cooperate with the historical minute writer."""
    if table not in TABLES: raise ValueError('Invalid target table')
    import fcntl
    daily=Path(daily_lock_path)
    minute=Path(historical_minute_lock_path)
    daily.parent.mkdir(parents=True,exist_ok=True)
    if daily.is_symlink() or minute.is_symlink(): raise ValueError('Unexpected lock symlink')
    with daily.open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        try:
            if table == 'min_k':
                with minute.open('a+b') as historic:
                    fcntl.flock(historic,fcntl.LOCK_EX)
                    try: yield
                    finally: fcntl.flock(historic,fcntl.LOCK_UN)
            else:
                yield
        finally:
            fcntl.flock(lock,fcntl.LOCK_UN)


@contextmanager
def checked_writer_lock(db, table, expected_uuids, daily_lock_path, historical_minute_lock_path):
    """Check table identity and pending mutations while holding writer locks."""
    if table not in TABLES or table not in expected_uuids:
        raise ValueError('Invalid target identity')
    query=("SELECT toString(uuid) AS uuid,engine FROM system.tables WHERE database='hku_data' AND name='"
           +table+"'")
    def check():
        rows=db.rows(query)
        if len(rows) != 1 or rows[0] != dict(uuid=expected_uuids[table],engine='MergeTree'):
            raise ValueError('Target table identity changed')
    scope = getattr(db, 'parallel_writer_scope', None)
    guard = scope.table_lock if scope is not None else writer_lock
    with guard(table,daily_lock_path,historical_minute_lock_path):
        check()
        pending=db.rows("SELECT mutation_id FROM system.mutations WHERE database='hku_data' AND `table`='"
                        +table+"' AND NOT is_done LIMIT 1")
        if pending: raise ValueError('Target table has an unfinished mutation')
        yield
        check()
