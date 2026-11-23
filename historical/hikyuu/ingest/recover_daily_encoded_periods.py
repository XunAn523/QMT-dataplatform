"""Reconcile source-preserving intraday periods skipped by an earlier daily run.

The original daily result and source bundle remain immutable. This tool only
handles already-captured intraday source records and never revises conflicts.
"""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import re

from historical.hikyuu.ingest.daily_market_bundle import encode_candidates, load_bundle
from historical.hikyuu.ingest.daily_market_calendar import valid_open
from historical.hikyuu.ingest.daily_market_calendar_bundle import load as load_calendar
from historical.hikyuu.ingest.daily_market_coordination import checked_writer_lock, validate_layout
from historical.hikyuu.ingest.daily_market_insert import insert_missing
from historical.hikyuu.ingest.daily_market_run_plan import load_plan
from historical.hikyuu.ingest.daily_scratch_publication import _save, digest as content_digest
from historical.hikyuu.ingest.preflight_daily_market_classes import compare, target_rows
from historical.hikyuu.ingest.run_daily_market_delivery import (
    BASE, CALENDAR_ROOT, CONTROL, PLAN_ROOT, RUN_ROOT, auth_and_db,
)

TABLES=frozenset(('min15_k','min30_k','min60_k','hour2_k'))


def eligible(ack,code,day,plan_sha,digest,table):
    if (not isinstance(ack,dict) or ack.get('schema')!='terminal-daily-symbol-result-v1'
            or (ack.get('code'),ack.get('trade_day'),ack.get('plan_sha256'),ack.get('bundle_sha256'))
                != (code,day,plan_sha,digest)
            or ack.get('status')!='SYMBOL_PARTIAL_REQUIRES_REVIEW'
            or ack.get('cache_cleanup_authorized') is not False):
        raise ValueError('Original partial result identity differs')
    matches=[item for item in ack.get('periods',[]) if item.get('table')==table]
    if len(matches)!=1: raise ValueError('Original result period identity differs')
    return matches[0].get('status')=='SOURCE_REVIEW_REQUIRED'


def reconcile(db,code,day,table,digest,rows,evidence,control,*,execute,lock_factory):
    if table not in TABLES or evidence.get('status')!='ENCODED_NOT_APPROVED' or evidence.get('other_loss_rows'):
        raise ValueError('Period is not eligible for source-preserving reconciliation')
    with lock_factory(table):
        before=compare(rows,target_rows(db,table,code,rows))
        base=dict(code=code,table=table,bundle_sha256=digest,source_rows=len(rows),
                  source_ohlc_anomaly_rows=evidence.get('source_ohlc_anomaly_rows',0),
                  source_ohlc_anomaly_examples=evidence.get('source_ohlc_anomaly_examples',[]),
                  encoding_loss_rows=evidence.get('encoding_loss_rows',0),
                  encoding_loss_examples=evidence.get('losses',[]),before=before)
        if any(before.get(key,0) for key in ('conflicting_keys','duplicate_rows','target_only_keys')):
            return dict(base,status='TARGET_REQUIRES_REVIEW',production_writes=False)
        if not execute:
            return dict(base,status='PREFLIGHT_PASSED',production_writes=False)
        quality=dict(schema='daily-source-quality-evidence-v1',code=code,trade_day=day,table=table,
                     bundle_sha256=digest,candidate_sha256=content_digest(rows),
                     source_ohlc_anomaly_rows=base['source_ohlc_anomaly_rows'],
                     source_ohlc_anomaly_examples=base['source_ohlc_anomaly_examples'],
                     encoding_loss_rows=base['encoding_loss_rows'],
                     encoding_loss_examples=base['encoding_loss_examples'])
        quality_path=Path(control)/'exception-repair-evidence'/day/code.replace('.','_')/table/(digest+'.json')
        if quality_path.is_symlink(): raise ValueError('Unexpected repair evidence symlink')
        if quality_path.exists():
            if json.loads(quality_path.read_text(encoding='utf-8'))!=quality:
                raise ValueError('Existing repair evidence differs')
        else:
            quality_path.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
            _save(quality_path,quality)
        journal=Path(control)/'exception-repairs'/day/code.replace('.','_')/table/digest
        receipt=insert_missing(db,table,code,day,rows,journal,digest)
        after=compare(rows,target_rows(db,table,code,rows))
        if (after['source_rows']!=after['identical_rows']
                or any(after.get(key,0) for key in ('missing_rows','conflicting_keys','duplicate_rows','target_only_keys'))):
            raise ValueError('Repair readback differs; do not retry')
        return dict(base,status='PERIOD_RECONCILED',after=after,replay=receipt['replay'],quality_evidence=str(quality_path),
                    inserted_this_run=receipt['inserted_this_run'],
                    production_writes=bool(receipt['inserted_this_run']))


def main():
    import fcntl
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-sha256',required=True)
    parser.add_argument('--calendar-sha256',required=True)
    parser.add_argument('--mode',choices=('preflight','execute'),default='preflight')
    args=parser.parse_args()
    if os.name!='posix' or os.geteuid()!=0: raise RuntimeError('Run as root on Linux')
    if any(not re.fullmatch(r'[0-9a-f]{64}',value) for value in (args.plan_sha256,args.calendar_sha256)):
        raise ValueError('Invalid digest')
    plan_path=PLAN_ROOT/('plan_'+args.plan_sha256+'.json')
    if plan_path.is_symlink() or not plan_path.is_file(): raise ValueError('Unexpected plan path')
    plan=load_plan(plan_path.read_bytes(),args.plan_sha256)
    day=plan['trade_day']
    calendar=load_calendar(CALENDAR_ROOT/('calendar_'+args.calendar_sha256+'.json'),
                           args.calendar_sha256,args.plan_sha256,day)
    root=RUN_ROOT/('run_'+args.plan_sha256)
    ack_root=root/'hikyuu_terminal_daily_results'
    incoming=root/'hikyuu_terminal_samples'
    if any(p.is_symlink() or not p.is_dir() for p in (root,ack_root,incoming)):
        raise ValueError('Unexpected daily delivery directory')
    _,db=auth_and_db()
    identities=validate_layout(db)
    allowed={row['symbol'] for row in plan['securities']}
    counts=Counter()
    if CONTROL.is_symlink() or not CONTROL.is_dir(): raise ValueError('Unexpected control directory')
    lock_path=CONTROL/'worker.lock'
    if lock_path.is_symlink(): raise ValueError('Unexpected worker lock')
    with lock_path.open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        for path in sorted(ack_root.glob('*.json')):
            if path.is_symlink() or not re.fullmatch(r'[0-9a-f]{64}\.json',path.name) or path.stat().st_size>65536:
                raise ValueError('Unexpected daily result file')
            ack=json.loads(path.read_text(encoding='utf-8'))
            if ack.get('status')!='SYMBOL_PARTIAL_REQUIRES_REVIEW': continue
            code,digest=ack.get('code'),path.stem
            if code not in allowed or not valid_open(calendar,code[-2:],day):
                raise ValueError('Result outside verified plan or calendar')
            folder=incoming/('sample_'+digest[:24])
            source,raw=load_bundle(folder,digest)
            if (source['code'],source['trade_day'])!=(code,day): raise ValueError('Source identity differs')
            candidates,evidence=encode_candidates(source,raw)
            for table in sorted(TABLES):
                if not eligible(ack,code,day,args.plan_sha256,digest,table): continue
                if table not in candidates or evidence[table].get('other_loss_rows',0): continue
                try:
                    result=reconcile(db,code,day,table,digest,candidates[table],evidence[table],CONTROL,
                        execute=args.mode=='execute',lock_factory=lambda t:checked_writer_lock(
                            db,t,identities,CONTROL/'daily-writer.lock',BASE/'minute-production-writer.lock'))
                except Exception as exc:
                    result=dict(code=code,table=table,bundle_sha256=digest,status='RECONCILIATION_REQUIRES_REVIEW',
                                error_type=type(exc).__name__,production_writes='UNKNOWN')
                counts[result['status']]+=1
                print(json.dumps(dict(event='DAILY_PERIOD_REPAIR',**result),ensure_ascii=True),flush=True)
    print(json.dumps(dict(status='DAILY_INTRADAY_RECONCILIATION_FINISHED',mode=args.mode,
                          counts=dict(counts),original_results_preserved=True,cache_deleted=False),ensure_ascii=True),flush=True)


if __name__=='__main__': main()
