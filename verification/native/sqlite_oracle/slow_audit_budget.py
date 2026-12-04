"""Persistent daily reservation budget for rare raw diagnostics, not market state."""
from datetime import date
import json,os
from uuid import uuid4
import sqlite3
from contextlib import closing


def reserve(root,day,size,*,max_bytes=64*1024*1024,max_records=16384):
    if date.fromisoformat(day).isoformat()!=day or type(size) is not int or size<0:raise ValueError('slow evidence identity')
    path=root/('l2-slow-budget-'+day+'.json')
    if path.is_symlink():raise ValueError('slow budget symlink')
    value=dict(schema='l2-slow-audit-budget.v1',reserved_bytes=0,reserved_records=0,rejected_records=0)
    if path.exists():
        if path.stat().st_size>4096:raise ValueError('slow budget size')
        value=json.loads(path.read_bytes())
        if value.get('schema')!='l2-slow-audit-budget.v1' or any(type(value.get(k)) is not int or value[k]<0
            for k in ('reserved_bytes','reserved_records','rejected_records')):raise ValueError('slow budget counters')
    accepted=value['reserved_bytes']+size<=max_bytes and value['reserved_records']<max_records
    if accepted:value['reserved_bytes']+=size;value['reserved_records']+=1
    else:value['rejected_records']+=1
    temporary=path.with_name('.slow-budget-'+uuid4().hex)
    flags=os.O_CREAT|os.O_EXCL|os.O_WRONLY|getattr(os,'O_NOFOLLOW',0)
    fd=os.open(temporary,flags,0o600)
    with os.fdopen(fd,'wb') as handle:
        handle.write(json.dumps(value,sort_keys=True).encode());handle.flush();os.fsync(handle.fileno())
    os.replace(temporary,path)
    if hasattr(os,'O_DIRECTORY'):
        fd=os.open(root,os.O_RDONLY|os.O_DIRECTORY)
        try:os.fsync(fd)
        finally:os.close(fd)
    return accepted


def reserve_once(root,day,size,identity,*,max_bytes=64*1024*1024,max_records=16384):
    """Atomic bounded per-day reservation identity; JSON remains a compatible mirror.

    Existing reservation totals are imported conservatively. A retry/crash before
    audit INSERT cannot charge an immutable event twice. No reservation is reset
    by realtime cleanup. Reviewed historical quota housekeeping is explicit.
    """
    import re
    if (date.fromisoformat(day).isoformat()!=day or type(size) is not int or size<0
            or not re.fullmatch('[0-9a-f]{32}',identity)):
        raise ValueError('slow reservation identity')
    path=root/('l2-audit-budget-'+day+'.sqlite3')
    mirror=root/('l2-slow-budget-'+day+'.json')
    if path.is_symlink() or mirror.is_symlink():raise ValueError('slow reservation symlink')
    if not path.exists() and len(list(root.glob('l2-audit-budget-????-??-??.sqlite3')))>=32:
        raise RuntimeError('slow reservation file capacity exhausted; review required')
    legacy=dict(reserved_bytes=0,reserved_records=0,rejected_records=0)
    if mirror.exists():
        if mirror.stat().st_size>4096:raise ValueError('slow budget size')
        legacy=json.loads(mirror.read_bytes())
        if any(type(legacy.get(k)) is not int or legacy[k]<0 for k in ('reserved_bytes','reserved_records','rejected_records')):
            raise ValueError('slow budget counters')
    with closing(sqlite3.connect(path,isolation_level=None)) as db:
        db.execute('PRAGMA journal_mode=DELETE');db.execute('PRAGMA synchronous=FULL')
        pages=4*1024*1024//db.execute('PRAGMA page_size').fetchone()[0]
        if db.execute(f'PRAGMA max_page_count={pages}').fetchone()[0]>pages:
            raise RuntimeError('slow reservation ledger capacity exceeded')
        db.executescript('CREATE TABLE IF NOT EXISTS totals(k TEXT PRIMARY KEY,v INTEGER);'
                         'CREATE TABLE IF NOT EXISTS reservations(id TEXT PRIMARY KEY,size INTEGER);')
        db.execute('BEGIN IMMEDIATE')
        try:
            totals={k:max(v,dict(db.execute('SELECT k,v FROM totals')).get(k,0)) for k,v in legacy.items()
                    if k in ('reserved_bytes','reserved_records','rejected_records')}
            previous=db.execute('SELECT size FROM reservations WHERE id=?',(identity,)).fetchone()
            if previous is not None:
                if previous[0]!=size:raise ValueError('slow reservation bytes changed')
                accepted=True
            else:
                accepted=totals['reserved_bytes']+size<=max_bytes and totals['reserved_records']<max_records
                if accepted:
                    db.execute('INSERT INTO reservations VALUES(?,?)',(identity,size))
                    totals['reserved_bytes']+=size;totals['reserved_records']+=1
                else:totals['rejected_records']+=1
            db.executemany('INSERT OR REPLACE INTO totals VALUES(?,?)',totals.items());db.execute('COMMIT')
        except BaseException:db.execute('ROLLBACK');raise
    value=dict(schema='l2-slow-audit-budget.v1',**totals,authority=path.name)
    temporary=mirror.with_name('.slow-budget-'+uuid4().hex)
    fd=os.open(temporary,os.O_CREAT|os.O_EXCL|os.O_WRONLY|getattr(os,'O_NOFOLLOW',0),0o600)
    with os.fdopen(fd,'wb') as handle:handle.write(json.dumps(value,sort_keys=True).encode());handle.flush();os.fsync(handle.fileno())
    os.replace(temporary,mirror)
    return accepted
