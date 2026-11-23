"""Bounded, owner-only preopen purge. No historical or exception store access."""
from datetime import date
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import time

from realtime.maintenance.reset_realtime_state import path_guard,SESSION_TABLES,WAL_TABLES
from realtime.split_runtime.infra import encode
from realtime.split_runtime.protocol import day_of,timestamp


def _schema(path,tables):
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=.5)) as db:
        if db.execute('PRAGMA journal_mode').fetchone()[0]!='delete':raise ValueError('unsupported realtime journal mode')
        if {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}!=tables:
            raise ValueError('unrecognized realtime cache schema')


def clear_lane_cache(owner,now_ns,*,writers_joined,clock=None):
    owner.guard()
    day=day_of(now_ns)
    if (writers_joined is not True or owner.lane not in ('l1','l2')
            or not timestamp(day,8,50)<=now_ns<timestamp(day,9,15)):
        raise ValueError('joined realtime owner and preopen window required')
    clock=time.time_ns if clock is None else clock
    deadline=time.monotonic()+60
    def expired():
        at=clock()
        return time.monotonic()>=deadline or day_of(at)!=day or not timestamp(day,8,50)<=at<timestamp(day,9,15)
    def check():
        if expired():raise TimeoutError('preopen cache reset time budget')
    check()
    root=path_guard(owner.root)
    if root.name!='realtime-split':raise ValueError('dedicated realtime root required')
    plans=[];directories=[]
    # Only ISO session directories in this private realtime namespace. Empty
    # old owned files are removed, so the inventory does not grow every day.
    for directory in root.iterdir():
        check()
        try:
            if date.fromisoformat(directory.name).isoformat()!=directory.name or directory.name>day:continue
        except ValueError:continue
        directory=path_guard(directory)
        if not directory.is_dir():raise ValueError('session directory required')
        session=path_guard(directory/(owner.lane+'.sqlite3'))
        owned=[]
        if session.exists():
            _schema(session,SESSION_TABLES)
            with closing(sqlite3.connect(session.as_uri()+'?mode=ro',uri=True,timeout=.5)) as db:
                row=db.execute("SELECT v,h FROM meta WHERE k='identity'").fetchone()
            from hashlib import sha256
            expected=dict(schema='split-session.v1',day=directory.name,lane=owner.lane)
            if row is None or sha256(row[0]).hexdigest()!=row[1] or json.loads(row[0])!=expected:
                raise ValueError('realtime session ownership mismatch')
            owned.append(dict(path=session,kind='session',tables=SESSION_TABLES))
        if owner.lane=='l1':
            for wal in directory.glob('l1-minute-wal-*'):
                wal=path_guard(wal)
                marker=path_guard(wal/'ownership.json')
                if json.loads(marker.read_text(encoding='utf-8')).get('schema')!='l1-minute-wal.v4':
                    raise ValueError('unknown owned minute WAL')
                allowed={'ownership.json','l1-minute.sqlite3','l1-minute.sqlite3-journal'}
                if any(p.name not in allowed or p.is_symlink() for p in wal.iterdir()):
                    raise ValueError('unrelated object in minute WAL')
                path=path_guard(wal/'l1-minute.sqlite3');_schema(path,WAL_TABLES)
                owned.append(dict(path=path,kind='wal',tables=WAL_TABLES))
        if owned:directories.append(directory)
        plans.extend(owned)
        if len(directories)>32 or len(plans)>128:raise ValueError('preopen cache inventory budget')
    if sum(item['path'].stat().st_size for item in plans)>512*1024**2:
        raise ValueError('preopen cache byte budget')
    counts=dict(session_files=0,wal_files=0,pruned_old_files=0)
    for item in plans:
        check()
        path=item['path']
        with closing(sqlite3.connect(path.as_uri()+'?mode=rw',uri=True,timeout=.5,isolation_level=None)) as db:
            db.set_progress_handler(lambda:int(expired()),1000)
            db.execute('PRAGMA synchronous=FULL');db.execute('BEGIN IMMEDIATE')
            try:
                if item['kind']=='session':
                    db.execute("DELETE FROM meta WHERE k!='identity'")
                    db.execute('DELETE FROM decisions');db.execute('DELETE FROM outbox')
                else:
                    for table in sorted(WAL_TABLES-{'state'}):db.execute('DELETE FROM '+table)
                    db.execute('UPDATE state SET watermark=NULL WHERE id=1')
                db.execute('COMMIT')
            except BaseException:
                db.set_progress_handler(None,0)
                if db.in_transaction:db.execute('ROLLBACK')
                raise
            check()
            db.execute('VACUUM')
        counts['session_files' if item['kind']=='session' else 'wal_files']+=1
        directory=path.parent if item['kind']=='session' else path.parent.parent
        if directory.name<day:
            check()
            path.unlink()
            path.with_name(path.name+'-journal').unlink(missing_ok=True)
            if item['kind']=='wal':
                (path.parent/'ownership.json').unlink();path.parent.rmdir()
            counts['pruned_old_files']+=1
    for directory in directories:
        if directory.name<day:
            try:directory.rmdir()
            except OSError:pass  # Other lane or unrelated files remain owned by their caller.
    return counts
