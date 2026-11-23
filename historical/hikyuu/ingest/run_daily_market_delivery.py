"""Process one daily delivery from its frozen plan; preflight is the default.

This command is not a timer. Run only after source/calendar acceptance and
terminal/history lock compatibility have been established.
"""
import argparse
import json
import os
from pathlib import Path
import re
import sys

from historical.hikyuu.ingest.daily_market_bundle import encode_candidates, load_bundle
from historical.hikyuu.ingest.daily_market_calendar import valid_open
from historical.hikyuu.ingest.daily_market_calendar_bundle import load as load_calendar
from historical.hikyuu.ingest.daily_market_coordination import checked_writer_lock, validate_layout
from historical.hikyuu.ingest.daily_market_run_plan import load_plan
from historical.hikyuu.ingest.daily_market_server import process_delivery
from historical.hikyuu.ingest.preflight_daily_market_classes import compare, target_rows

ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT/'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db
from test_qmt_isolated import BASE

DELIVERY=Path('/data/projects/test_home/deliveries/historical')
PLAN_ROOT=DELIVERY/'hikyuu_market_daily_plans'
CALENDAR_ROOT=DELIVERY/'hikyuu_market_daily_calendars'
RUN_ROOT=DELIVERY/'hikyuu_terminal_daily'
CONTROL=BASE/'terminal-market-daily'


def run(db,plan,calendar,folder,bundle_sha,mode,control,minute_lock):
    report,raw=load_bundle(folder,bundle_sha)
    code,day=report['code'],report['trade_day']
    if plan['trade_day'] != day or code not in {r['symbol'] for r in plan['securities']}:
        raise ValueError('Delivery is outside the daily plan')
    if not valid_open(calendar,code[-2:],day):
        return dict(status='TRADING_DAY_UNCONFIRMED',code=code,trade_day=day,production_writes=False)
    if db.rows('SELECT timezone() AS timezone')[0]['timezone'] != 'Asia/Shanghai':
        raise ValueError('Unexpected database timezone')
    identities=validate_layout(db)
    if mode == 'preflight':
        candidates,evidence=encode_candidates(report,raw)
        periods=[]
        for table,item in evidence.items():
            entry=dict(table=table,source=item)
            if table in candidates:
                entry['comparison']=compare(candidates[table],target_rows(db,table,code,candidates[table]))
            periods.append(entry)
        return dict(status='DAILY_DELIVERY_PREFLIGHT_NO_WRITES',code=code,trade_day=day,
                    bundle_sha256=bundle_sha,periods=periods,production_writes=False)
    if mode != 'execute': raise ValueError('Invalid execution mode')
    return process_delivery(db,plan,calendar,folder,bundle_sha,control,
             lock_factory=lambda table:checked_writer_lock(db,table,identities,control/'daily-writer.lock',minute_lock))


def main():
    import fcntl
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-sha256',required=True)
    parser.add_argument('--calendar-sha256',required=True)
    parser.add_argument('--bundle-sha256',required=True)
    parser.add_argument('--mode',choices=('preflight','execute'),default='preflight')
    args=parser.parse_args()
    if os.name != 'posix' or os.geteuid() != 0: raise RuntimeError('Run on Linux via sudo')
    for value in (args.plan_sha256,args.calendar_sha256,args.bundle_sha256):
        if not re.fullmatch(r'[0-9a-f]{64}',value): raise ValueError('Invalid digest')
    plan_path=PLAN_ROOT/('plan_'+args.plan_sha256+'.json')
    calendar_path=CALENDAR_ROOT/('calendar_'+args.calendar_sha256+'.json')
    folder=RUN_ROOT/('run_'+args.plan_sha256)/'hikyuu_terminal_samples'/('sample_'+args.bundle_sha256[:24])
    for path in (plan_path,calendar_path,folder):
        if path.is_symlink() or path.resolve(strict=True) != path:
            raise ValueError('Delivery path is not the expected real path')
    if not plan_path.is_file() or plan_path.stat().st_size > 4*1024*1024:
        raise ValueError('Invalid daily plan file')
    plan=load_plan(plan_path.read_bytes(),args.plan_sha256)
    calendar=load_calendar(calendar_path,args.calendar_sha256,args.plan_sha256,plan['trade_day'])
    CONTROL.mkdir(mode=0o700,parents=True,exist_ok=True)
    if CONTROL.is_symlink(): raise ValueError('Invalid control path')
    _,db=auth_and_db()
    with (CONTROL/'worker.lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            result=run(db,plan,calendar,folder,args.bundle_sha256,args.mode,
                       CONTROL,BASE/'minute-production-writer.lock')
            print(json.dumps(result,ensure_ascii=True),flush=True)
        finally:
            fcntl.flock(lock,fcntl.LOCK_UN)


if __name__ == '__main__':
    main()
