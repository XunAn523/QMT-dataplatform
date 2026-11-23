"""Reject unresolved daily or other recent writes before a recent repair.

The caller must hold the shared table writer lock while invoking these checks
and throughout the following comparison and write. This is a journal guard,
not evidence that outside writers follow the same lock.
"""
from datetime import date
from functools import lru_cache
import json
from pathlib import Path
import re

from historical.hikyuu.ingest.daily_market_process_symbol import _period_days
from historical.hikyuu.ingest.recent_market_periods import LONG_TABLES, TABLES, period_bounds


def _directory(path, *, required=False):
    if path.is_symlink():
        raise ValueError('Unexpected write-journal symlink')
    if not path.exists():
        if required: raise ValueError('Required write-journal directory missing')
        return False
    if not path.is_dir(): raise ValueError('Invalid write-journal directory')
    return True


@lru_cache(maxsize=64)
def _plan_names(root, modified):
    del modified
    return tuple(sorted(item.name for item in Path(root).iterdir()
                        if re.fullmatch(r'[0-9a-f]{64}', item.name)))


def _plans(recent_root, current_plan):
    if not re.fullmatch(r'[0-9a-f]{64}', current_plan): raise ValueError('Invalid recent plan identity')
    if not _directory(recent_root, required=True): raise ValueError('Missing recent journal root')
    names=_plan_names(str(recent_root),recent_root.stat().st_mtime_ns)
    if current_plan not in names: raise ValueError('Current recent journal missing')
    for name in names:
        path=recent_root/name
        _directory(path,required=True)
        yield name,path


def _runs_table(root,day,code,table):
    path=root
    for item in ('runs',day,code.replace('.','_'),table):
        path=path/item
        if not _directory(path): return None
    return path


def _check_runs(root,table,code,day,skip):
    directory=_runs_table(root,day,code,table)
    if directory is None: return
    for folder in directory.iterdir():
        if not re.fullmatch(r'[0-9a-f]{64}',folder.name): continue
        _directory(folder,required=True)
        if folder.name==skip: continue
        for kind in ('insert','revision'):
            _verified_attempt(folder,kind,table,code,day,folder.name)


def _verified_attempt(folder,kind,table,code,day,digest):
    marker=folder/(kind+'-attempt.json'); receipt=folder/(kind+'-completed.json')
    if marker.is_symlink() or receipt.is_symlink(): raise ValueError('Unexpected write journal link')
    if not marker.exists():
        if receipt.exists(): raise ValueError('Write receipt lacks attempt')
        return
    if (not marker.is_file() or marker.stat().st_size>65536 or not receipt.is_file()
            or receipt.stat().st_size>65536):
        raise ValueError('Prior write requires reconciliation')
    value=json.loads(marker.read_bytes()); result=json.loads(receipt.read_bytes())
    identity=value.get('identity') if isinstance(value,dict) else None
    if (not isinstance(identity,dict) or not isinstance(result,dict)
            or value.get('status')!='VERIFIED' or identity.get('table')!=table or identity.get('code')!=code
            or identity.get('trade_day' if kind=='insert' else 'as_of')!=day
            or identity.get('bundle_sha256' if kind=='insert' else 'snapshot_sha256')!=digest
            or result.get('status')!=('DAILY_PERIOD_INSERT_VERIFIED' if kind=='insert' else 'DAILY_PERIOD_REVISION_VERIFIED')
            or result.get('identity')!=identity or not isinstance(value.get('query_id'),str)
            or not re.fullmatch(r'terminal-daily-'+kind+r'-[0-9a-f]{32}',value['query_id'])
            or result.get('query_id')!=value['query_id']):
        raise ValueError('Prior write requires reconciliation')


def guard_short(daily_root,recent_root,current_plan,table,code,day,digest):
    if (table not in TABLES or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',code)
            or date.fromisoformat(day).isoformat()!=day or not re.fullmatch(r'[0-9a-f]{64}',digest)):
        raise ValueError('Invalid recent write identity')
    daily_root,recent_root=Path(daily_root),Path(recent_root)
    _directory(daily_root,required=True)
    _check_runs(daily_root,table,code,day,'')
    for name,root in _plans(recent_root,current_plan):
        _check_runs(root,table,code,day,digest if name==current_plan else '')


def _check_closed(root,table,code,day,skip):
    end=period_bounds(table,day)[1].isoformat()
    path=root
    for item in ('closed-runs',code.replace('.','_'),table,end):
        path=path/item
        if not _directory(path): return
    for folder in path.iterdir():
        if not re.fullmatch(r'[0-9a-f]{64}',folder.name): continue
        _directory(folder,required=True)
        if folder.name==skip: continue
        marker=folder/'insert-attempt.json'; receipt=folder/'insert-completed.json'
        if marker.is_symlink() or receipt.is_symlink(): raise ValueError('Unexpected closed journal link')
        if not marker.exists():
            if receipt.exists(): raise ValueError('Closed receipt lacks attempt')
            continue
        if not marker.is_file() or marker.stat().st_size>65536:
            raise ValueError('Closed write requires reconciliation')
        value=json.loads(marker.read_bytes()); identity=value.get('identity',{})
        old_day=identity.get('trade_day')
        if not isinstance(old_day,str) or period_bounds(table,old_day)[1].isoformat()!=end:
            raise ValueError('Closed write requires reconciliation')
        _verified_attempt(folder,'insert',table,code,old_day,folder.name)


def guard_daily(recent_root,table,code,day):
    """Protect a daily write from unresolved recent writes under the same lock."""
    if (table not in TABLES and table not in LONG_TABLES) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',code):
        raise ValueError('Invalid daily write identity')
    if date.fromisoformat(day).isoformat()!=day: raise ValueError('Invalid daily write day')
    recent_root=Path(recent_root)
    if not _directory(recent_root): return
    for name in _plan_names(str(recent_root),recent_root.stat().st_mtime_ns):
        root=recent_root/name
        _directory(root,required=True)
        _check_runs(root,table,code,day,'')
        if table in LONG_TABLES: _check_closed(root,table,code,day,'')


def guard_closed(daily_root,recent_root,current_plan,table,code,day,digest):
    if (table not in LONG_TABLES or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',code)
            or date.fromisoformat(day).isoformat()!=day or not re.fullmatch(r'[0-9a-f]{64}',digest)):
        raise ValueError('Invalid closed-period write identity')
    daily_root,recent_root=Path(daily_root),Path(recent_root)
    _directory(daily_root,required=True)
    _check_runs(daily_root,table,code,day,'')
    runs=daily_root/'runs'
    if _directory(runs):
        for previous in _period_days(str(runs),runs.stat().st_mtime_ns,table,day):
            _check_runs(daily_root,table,code,previous,'')
    for name,root in _plans(recent_root,current_plan):
        _check_closed(root,table,code,day,digest if name==current_plan else '')
