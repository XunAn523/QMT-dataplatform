"""15:40 cleanup of explicitly owned realtime session objects only."""
import json
from pathlib import Path
import sqlite3
import time

from realtime.split_runtime.protocol import day_of, timestamp

CLEANUP_BACKOFF_SECONDS=(10,20,30)


def retry_l1_cleanup(action, *, stop, observe, clock=time.monotonic):
    """Only the isolated Bar thread waits; no retry of unknown/unsafe errors.

    Up to four idempotent attempts, 60 seconds total backoff. No local cleanup
    receipt is fabricated; the action must confirm the remote empty partition.
    """
    from realtime.intraday_quote_bars.clickhouse_minute_backend import ClickHouseBackendError
    failures=0;first_error=last_error=None
    def report(phase,attempt):
        observe(dict(phase=phase,attempt=attempt,failures=failures,
            first_error=first_error,last_error=last_error))
    for attempt in range(1,len(CLEANUP_BACKOFF_SECONDS)+2):
        if stop.is_set():report('INTERRUPTED',attempt);return False
        report('RUNNING',attempt)
        try:result=action()
        except ClickHouseBackendError as error:
            failures+=1;last_error=error.safe_details()
            if first_error is None:first_error=last_error
            if not error.retryable or attempt>len(CLEANUP_BACKOFF_SECONDS):
                report('EXHAUSTED',attempt);raise
            deadline=clock()+CLEANUP_BACKOFF_SECONDS[attempt-1]
            while clock()<deadline:
                report('RETRY_WAIT',attempt)
                if stop.wait(min(1,deadline-clock())):
                    report('INTERRUPTED',attempt);return False
            continue
        report('DONE' if result else 'UNCONFIRMED',attempt)
        return result


def clean_owned_wals(owner, day, roots):
    for root in roots:
        root = Path(root)
        if root.parent != owner.root / day or not root.name.startswith('l1-minute-wal-'):
            raise ValueError('cleanup WAL outside session ownership')
        if root.is_symlink() or any(p.is_symlink() for p in root.parents):
            raise ValueError('cleanup symlink rejected')
        manifest = json.loads((root / 'ownership.json').read_text())
        if manifest.get('schema') != 'l1-minute-wal.v4':
            raise ValueError('unknown WAL schema; do not clean')
        allowed = {'ownership.json', 'l1-minute.sqlite3', 'l1-minute.sqlite3-journal'}
        if any(item.name not in allowed or item.is_symlink() for item in root.iterdir()):
            raise ValueError('unrelated object in owned WAL')
        with sqlite3.connect(root / 'l1-minute.sqlite3', isolation_level=None) as db:
            db.execute('BEGIN IMMEDIATE')
            for table in ('facts', 'commits', 'loss_receipts', 'auction_checkpoint', 'auction_consumed'):
                db.execute('DELETE FROM ' + table)
            db.execute('UPDATE state SET watermark=NULL WHERE id=1')
            db.execute('COMMIT')
            db.execute('VACUUM')


def clean_session(*, owner, state, now_ns, io, storage=None, wals=(), close_wal=None, incident):
    day = state.day
    if day_of(now_ns) != day or now_ns < timestamp(day, 15, 40):
        raise ValueError('cleanup must belong to current session after 15:40')
    if state.get('cleaned', False):
        return False
    # No deletion while a timed-out HTTP request or checkpoint operation is in flight.
    io.close()
    cursor = ''
    while True:
        batch = state.pending_after(cursor, limit=64)
        if not batch: break
        for key, value, digest in batch:
            incident('DAY_END_UNCONFIRMED_WRITE', value.get('bar', {}).get('symbol', ''), {'key': key})
        cursor = batch[-1][0]
    if close_wal is not None:
        close_wal()
    if storage is not None:
        storage.clean_day(day, io_joined=True)
    clean_owned_wals(owner, day, wals)
    state.clean()
    return True
