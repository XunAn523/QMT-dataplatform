"""Explicit operator reset of ONE realtime day, with all owning writers stopped.

Exception stores, global raw journals and historical databases are outside the
allowlist. Clearing a session for restart intentionally does NOT mark it cleaned:
the normal runtime must resume from the first new event, with a coverage gap.
"""
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sqlite3

SESSION_TABLES=frozenset(('meta','decisions','outbox'))
WAL_TABLES=frozenset(('state','facts','commits','loss_receipts','auction_checkpoint','auction_consumed'))


def file_hash(path):
    digest=sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda:stream.read(1024*1024),b''):digest.update(block)
    return digest.hexdigest()


def path_guard(path):
    path=Path(path)
    if not path.is_absolute() or path.is_symlink() or any(p.is_symlink() for p in path.parents):
        raise ValueError('absolute nonsymlink ownership required')
    return path


def plan_reset(root,day):
    root=path_guard(root)
    if root.name!='realtime-split' or date.fromisoformat(day).isoformat()!=day:
        raise ValueError('dedicated realtime root and exact day required')
    directory=path_guard(root/day)
    plans=[]
    for lane in ('l1','l2'):
        path=path_guard(directory/(lane+'.sqlite3'))
        with sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=.5) as db:
            if db.execute('PRAGMA journal_mode').fetchone()[0]!='delete':raise ValueError('unsupported session journal mode')
            tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if tables!=SESSION_TABLES:raise ValueError('unknown session schema')
            row=db.execute("SELECT v,h FROM meta WHERE k='identity'").fetchone()
            expected=dict(schema='split-session.v1',day=day,lane=lane)
            if row is None or sha256(row[0]).hexdigest()!=row[1] or json.loads(row[0])!=expected:
                raise ValueError('session ownership mismatch')
        plans.append(dict(path=path,kind='session',tables=SESSION_TABLES))
    roots=list(directory.glob('l1-minute-wal-*'))
    if len(roots)>64:raise ValueError('WAL inventory budget')
    for wal_root in roots:
        wal_root=path_guard(wal_root)
        marker=path_guard(wal_root/'ownership.json')
        ownership=json.loads(marker.read_text(encoding='utf8'))
        if ownership.get('schema')!='l1-minute-wal.v4':raise ValueError('unknown WAL ownership')
        allowed={'ownership.json','l1-minute.sqlite3','l1-minute.sqlite3-journal'}
        if any(p.name not in allowed or p.is_symlink() for p in wal_root.iterdir()):
            raise ValueError('unrelated object in owned WAL')
        path=path_guard(wal_root/'l1-minute.sqlite3')
        with sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=.5) as db:
            if db.execute('PRAGMA journal_mode').fetchone()[0]!='delete':raise ValueError('unsupported WAL journal mode')
            if {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}!=WAL_TABLES:
                raise ValueError('unknown WAL schema')
        plans.append(dict(path=path,kind='wal',tables=WAL_TABLES))
    if sum(item['path'].stat().st_size for item in plans)>256*1024**2:
        raise ValueError('reset backup budget')
    return plans


def reset_local_day(root,day,backup,*,approval,writers_stopped):
    if not approval or writers_stopped() is not True:raise ValueError('explicit approval and stopped writers required')
    plans=plan_reset(root,day)
    backup=path_guard(backup)
    if backup==Path(root) or Path(root) in backup.parents:raise ValueError('backup outside reset ownership required')
    if shutil.disk_usage(backup.parent).free<5*1024**3:raise ValueError('disk reserve')
    backup.mkdir(mode=0o700)
    # Validate all objects before the first write. Retain exact failed-run evidence.
    records=[]
    for index,item in enumerate(plans):
        path=item['path'];target=backup/(str(index)+'-'+path.name)
        if writers_stopped() is not True:raise RuntimeError('writer resumed during reset')
        shutil.copy2(path,target)
        records.append(dict(path=str(path),backup=str(target),bytes=path.stat().st_size,
            sha256=file_hash(target),kind=item['kind']))
    (backup/'manifest.json').write_text(json.dumps(records,indent=2),encoding='utf8')
    for item in plans:
        if writers_stopped() is not True:raise RuntimeError('writer resumed during reset')
        path=item['path']
        with sqlite3.connect(path.as_uri()+'?mode=rw',uri=True,timeout=.5,isolation_level=None) as db:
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
                db.execute('ROLLBACK');raise
            db.execute('VACUUM')
    return records
