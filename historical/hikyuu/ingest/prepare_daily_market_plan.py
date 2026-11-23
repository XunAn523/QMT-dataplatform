"""Freeze today's active Hikyuu stock/ETF/index universe without DB writes."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
import uuid

from historical.hikyuu.ingest.daily_market_run_plan import build_plan, canonical, load_plan
from historical.hikyuu.ingest.daily_scratch_publication import _save
from historical.hikyuu.ingest.daily_automation import REFERENCE_LABELS
from historical.hikyuu.ingest.daily_handoff_directory import prepare_handoff

ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT/'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db

OUTPUT=Path('/data/projects/test_home/deliveries/historical/hikyuu_market_daily_plans')
HANDOFF=OUTPUT.parent/'hikyuu_terminal_daily'


def persist(directory,payload):
    directory=Path(directory)
    if directory.is_symlink(): raise ValueError('Unexpected plan directory')
    directory.mkdir(mode=0o755,parents=True,exist_ok=True)
    digest=hashlib.sha256(payload).hexdigest()
    load_plan(payload,digest)
    target=directory/('plan_'+digest+'.json')
    temp=directory/('.'+uuid.uuid4().hex+'.partial')
    try:
        with temp.open('xb') as out:
            out.write(payload)
            out.flush()
            os.fsync(out.fileno())
        temp.chmod(0o644)
        try: os.link(temp,target)
        except FileExistsError:
            if target.is_symlink() or target.read_bytes()!=payload: raise ValueError('Existing plan differs')
        fd=os.open(directory,os.O_RDONLY)
        try: os.fsync(fd)
        finally: os.close(fd)
    finally:
        temp.unlink(missing_ok=True)
    return target,digest


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--trade-day',required=True)
    parser.add_argument('--publish-reference',action='store_true')
    parser.add_argument('--reference-status', choices=sorted(set(REFERENCE_LABELS)-{'REFERENCE_UNKNOWN_AT_PLAN'}))
    args=parser.parse_args()
    if args.reference_status and not args.publish_reference:
        parser.error('--reference-status requires --publish-reference')
    if os.name != 'posix' or os.geteuid()!=0: raise RuntimeError('Run on Linux via sudo')
    _,db=auth_and_db()
    catalog=db.rows("SELECT market,code,type,valid FROM hku_base.stock WHERE market IN ('SH','SZ','BJ') ORDER BY market,code")
    plan=build_plan(catalog,args.trade_day)
    path,digest=persist(OUTPUT,canonical(plan))
    reference=None
    if args.publish_reference:
        # The producer may start as soon as the reference is visible.
        prepare_handoff(HANDOFF,digest)
        reference=OUTPUT/('reference_'+plan['trade_day']+'.json')
        if reference.is_symlink(): raise ValueError('Invalid plan reference')
        pointer=dict(schema='terminal-daily-plan-reference-v1',trade_day=plan['trade_day'],plan_sha256=digest)
        if args.reference_status:
            pointer['reference_status']=args.reference_status
        _save(reference,pointer)
        reference.chmod(0o644)
    print(json.dumps(dict(status=plan['status'],trade_day=plan['trade_day'],securities=len(plan['securities']),
                          holdings=len(plan['holdings']),category_counts=plan['category_counts'],
                          catalog_coverage_verified=False,trading_calendar_verified=False,
                          production_writes=False,schedule_enabled=False,plan_sha256=digest,plan=str(path),
                          reference=str(reference) if reference else None)),flush=True)


if __name__=='__main__': main()
