"""Coordinate one captured symbol; the caller supplies calendar and locks.

This module provides no CLI or timer. The caller must authenticate the frozen
universe, verify the target layout, use root-owned control paths and provide a
daily lock plus the shared historical minute lock for min_k. Retain the source
bundle and per-day journals; write outcomes with ambiguity require review.
"""
from datetime import date
from functools import lru_cache
import json
import os
from pathlib import Path
import re

from historical.hikyuu.ingest.daily_market_bundle import encode_candidates, load_bundle
from historical.hikyuu.ingest.daily_suspension import SHORT_TABLES
from historical.hikyuu.ingest.daily_market_insert import LONG_TABLES, insert_missing
from historical.hikyuu.ingest.daily_market_revision import revise_owned
from historical.hikyuu.ingest.daily_scratch_publication import _save
from historical.hikyuu.ingest.long_period_revision_plan import check_receipt, digest
from historical.hikyuu.ingest.market_daily_schedule import PERIODS
from historical.hikyuu.ingest.terminal_long_period_evidence import natural_period_end


def guard_other_bundle_attempts(journal, table, code, day, bundle_sha256):
    """Never bypass an ambiguous prior write by changing the source digest."""
    parent=journal.parent
    if not parent.exists() and not parent.is_symlink(): return
    if parent.is_symlink() or not parent.is_dir(): raise ValueError('Invalid prior journal directory')
    for folder in parent.iterdir():
        if not re.fullmatch(r'[0-9a-f]{64}',folder.name): continue
        if folder.is_symlink() or not folder.is_dir(): raise ValueError('Invalid prior journal')
        if folder.name==bundle_sha256: continue
        for prefix in ('insert','revision'):
            marker=folder/(prefix+'-attempt.json'); receipt=folder/(prefix+'-completed.json')
            if marker.is_symlink() or receipt.is_symlink(): raise ValueError('Invalid prior write journal link')
            if not marker.exists() and not marker.is_symlink():
                if receipt.exists() or receipt.is_symlink(): raise ValueError('Prior receipt has no attempt')
                continue
            if (not marker.is_file() or marker.stat().st_size>65536
                    or not receipt.is_file() or receipt.stat().st_size>65536):
                raise ValueError('Invalid prior write attempt')
            value=json.loads(marker.read_text(encoding='utf-8'))
            completed=json.loads(receipt.read_text(encoding='utf-8'))
            identity=value.get('identity') if isinstance(value,dict) else None
            if (not isinstance(identity,dict) or value.get('status')!='VERIFIED'
                    or identity.get('table')!=table or identity.get('code')!=code
                    or identity.get('trade_day' if prefix=='insert' else 'as_of')!=day
                    or identity.get('bundle_sha256' if prefix=='insert' else 'snapshot_sha256')!=folder.name
                    or not isinstance(completed,dict) or completed.get('identity')!=identity
                    or completed.get('status')!=('DAILY_PERIOD_INSERT_VERIFIED' if prefix=='insert'
                                                else 'DAILY_PERIOD_REVISION_VERIFIED')
                    or not isinstance(value.get('query_id'),str)
                    or not re.fullmatch(r'terminal-daily-'+prefix+r'-[0-9a-f]{32}',value['query_id'])
                    or completed.get('query_id')!=value['query_id']):
                raise ValueError('Prior bundle write requires reconciliation; do not retry')


@lru_cache(maxsize=16)
def _run_days(path, directory_mtime_ns):
    del directory_mtime_ns
    result=[]
    for item in Path(path).iterdir():
        if not re.fullmatch(r'\d{4}-\d{2}-\d{2}',item.name): continue
        try: date.fromisoformat(item.name)
        except ValueError: continue
        result.append(item.name)
    return tuple(result)


@lru_cache(maxsize=256)
def _period_days(path,directory_mtime_ns,table,day):
    period_end=natural_period_end(LONG_TABLES[table],date.fromisoformat(day))
    return tuple(prior for prior in _run_days(path,directory_mtime_ns) if prior!=day
                 and natural_period_end(LONG_TABLES[table],date.fromisoformat(prior))==period_end)


def guard_prior_long_period_attempts(root, table, code, day):
    if table not in LONG_TABLES: return
    runs=root/'runs'
    if not runs.exists() and not runs.is_symlink(): return
    if runs.is_symlink() or not runs.is_dir(): raise ValueError('Invalid daily runs directory')
    for prior_day in _period_days(str(runs),runs.stat().st_mtime_ns,table,day):
        day_path=runs/prior_day; code_path=day_path/code.replace('.','_'); directory=code_path/table
        try: os.lstat(directory)
        except FileNotFoundError: continue
        if any(path.is_symlink() for path in (day_path,code_path,directory)):
            raise ValueError('Invalid prior period journal path')
        guard_other_bundle_attempts(directory/'unused',table,code,prior_day,'')


def process_symbol(db, bundle_folder, bundle_sha256, work_root, *, allowed_symbols, calendar_check, lock_factory,
                   allow_suspension=False, recent_root=None):
    """Process periods independently; a delivered bundle is not an ACK."""
    report,raw = load_bundle(bundle_folder,bundle_sha256)
    code, day = report['code'], report['trade_day']
    if code not in allowed_symbols: raise ValueError('Symbol outside authorized daily universe')
    candidates, evidence = encode_candidates(report,raw)
    if calendar_check(code[-2:],day) is not True:
        return dict(status='TRADING_DAY_UNCONFIRMED',code=code,trade_day=day,production_writes=False,periods=[])
    root=Path(work_root)
    root.mkdir(mode=0o700,parents=True,exist_ok=True)
    if root.is_symlink() or not root.is_dir(): raise ValueError('Invalid daily control root')
    results=[]
    for table,_ in PERIODS:
        source=evidence[table]
        result=dict(table=table,source_status=source['status'],
                    encoding_loss_rows=source.get('encoding_loss_rows',0),
                    other_loss_rows=source.get('other_loss_rows',0),
                    source_ohlc_anomaly_rows=source.get('source_ohlc_anomaly_rows',0),
                    source_ohlc_anomaly_examples=source.get('source_ohlc_anomaly_examples',[]))
        if source.get('source_status') is not None:
            result['source_reason']=source['source_status']
        if table not in candidates or source.get('other_loss_rows',0):
            result['status']=('SUSPENDED_NO_BARS' if allow_suspension and report.get('suspension_evidence') is not None
                              and table in SHORT_TABLES else 'SOURCE_REVIEW_REQUIRED')
            results.append(result)
            continue
        rows=candidates[table]
        journal=root/'runs'/day/code.replace('.','_')/table/bundle_sha256
        owner_path = root/'owners'/code.replace('.','_')/table/(str(rows[0]['date'])+'.json') if table in LONG_TABLES else None
        try:
            with lock_factory(table):
                guard_other_bundle_attempts(journal,table,code,day,bundle_sha256)
                guard_prior_long_period_attempts(root,table,code,day)
                if recent_root is not None:
                    from historical.hikyuu.ingest.recent_write_guard import guard_daily
                    guard_daily(recent_root,table,code,day)
                prior=None
                if owner_path is not None and owner_path.exists():
                    if owner_path.is_symlink() or not owner_path.is_file(): raise ValueError('Invalid ownership record')
                    prior=json.loads(owner_path.read_text(encoding='utf-8'))
                    body=check_receipt(prior,table,rows[0])
                    if date.fromisoformat(body['as_of']) > date.fromisoformat(day):
                        result['status']='STALE_SOURCE_SKIPPED'
                        results.append(result)
                        continue
                if prior is not None and prior['data']['row'] != rows[0]:
                    receipt=revise_owned(db,table,code,rows[0],as_of=day,snapshot_sha256=bundle_sha256,
                                         prior_receipt=prior,control=journal)
                    owned=True
                else:
                    receipt=insert_missing(db,table,code,day,rows,journal,bundle_sha256)
                    owned=(prior is not None or receipt['inserted_rows'] == 1) if owner_path is not None else False
                if owner_path is not None and owned:
                    body=dict(schema='terminal-daily-owned-period-receipt-v1',status='VERIFIED',table=table,
                              as_of=day,snapshot_sha256=bundle_sha256,row=rows[0])
                    owner_path.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
                    _save(owner_path,dict(data=body,sha256=digest(body)))
                result.update(status='VERIFIED',receipt_status=receipt['status'],
                              replay=receipt['replay'],production_writes=bool(receipt.get('inserted_this_run',0)
                                  or receipt.get('mutations_this_run',0)),
                              inserted_this_run=receipt.get('inserted_this_run',0),
                              mutations_this_run=receipt.get('mutations_this_run',0),
                              identical_rows=receipt.get('identical_rows',0),
                              source_rows=len(rows),owned=owned)
        except Exception as exc:
            # Do not automatically replay unknown write outcomes. The durable
            # per-period journal is used by the operator for reconciliation.
            # For intraday/day inserts, an exact readback of a previously empty
            # window can finish the journal without submitting another write.
            if table not in LONG_TABLES and (journal/'insert-attempt.json').is_file():
                try:
                    with lock_factory(table):
                        guard_other_bundle_attempts(journal,table,code,day,bundle_sha256)
                        if recent_root is not None:
                            from historical.hikyuu.ingest.recent_write_guard import guard_daily
                            guard_daily(recent_root,table,code,day)
                        recovered=insert_missing(db,table,code,day,rows,journal,bundle_sha256)
                    if recovered.get('recovered_from_unknown_outcome'):
                        result.update(status='VERIFIED',receipt_status=recovered['status'],
                                      replay=True,production_writes='UNKNOWN',
                                      inserted_this_run=0,mutations_this_run=0,
                                      identical_rows=recovered.get('identical_rows',0),
                                      source_rows=len(rows),owned=False,
                                      recovered_from_unknown_outcome=True)
                        results.append(result)
                        continue
                except Exception:
                    pass
            message=str(exc)
            credentials=getattr(db,'auth',{})
            if isinstance(credentials,dict) and credentials.get('pwd'):
                message=message.replace(str(credentials['pwd']),'[REDACTED]')
            result.update(status='REVIEW_REQUIRED',error_type=type(exc).__name__,
                          error=message[:200],production_writes='UNKNOWN')
        results.append(result)
    result = dict(status='SYMBOL_VERIFIED' if all(r['status']=='VERIFIED' for r in results)
                else 'SYMBOL_PARTIAL_REQUIRES_REVIEW',code=code,trade_day=day,
                bundle_sha256=bundle_sha256,cache_deleted=False,periods=results)
    if report.get('source_attempt') is not None:
        result['source_attempt']=report['source_attempt']
    if allow_suspension and report.get('suspension_evidence') is not None:
        result['suspension_evidence'] = report['suspension_evidence']
    return result
