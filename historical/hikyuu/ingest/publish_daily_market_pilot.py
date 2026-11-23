"""Publish four previously reviewed daily samples; no scheduler is enabled."""
import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from historical.hikyuu.ingest.daily_market_bundle import encode_candidates, load_bundle
from historical.hikyuu.ingest.daily_market_calendar_bundle import load as load_calendar
from historical.hikyuu.ingest.daily_market_run_plan import load_plan
from historical.hikyuu.ingest.market_daily_schedule import PERIODS
from historical.hikyuu.ingest.rehearse_daily_market_classes import SYMBOLS
from historical.hikyuu.ingest.run_daily_market_delivery import BASE, CALENDAR_ROOT, CONTROL, PLAN_ROOT, auth_and_db, run

ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT/'historical/hikyuu/migration'))
from test_qmt_isolated import PYTHON, compare_client

CLIENT = r'''
import json,sys
from pathlib import Path
import hikyuu as hku
p=json.load(sys.stdin)
def param(values):
    x=hku.Parameter()
    for key,value in values.items(): x[key]=value
    return x
if not hku.is_valid_license(): raise RuntimeError('Hikyuu license invalid')
sm=hku.StockManager.instance()
sm.set_plugin_path(str(Path(hku.__file__).parent/'plugin'))
conn=param(dict(type='clickhouse',host='127.0.0.1',port=str(p['port']),usr=p['user'],pwd=p['password']))
preload=param({k:False for k in 'day week month quarter halfyear year min min5 min15 min30 min60 hour2 timeline trans'.split()})
settings=param(dict(tmpdir=p['out'],datadir=p['out'],load_history_finance=False,load_stock_weight=False,lazy_preload=False,use_shm_server=False))
symbols=sorted({(x['market'],x['code']) for x in p['cases']})
sm.init(conn,conn,conn,preload,settings,hku.StrategyContext([m.lower()+c for m,c in symbols]))
types={'min_k':'MIN','min5_k':'MIN5','min15_k':'MIN15','min30_k':'MIN30','min60_k':'MIN60','hour2_k':'HOUR2',
       'day_k':'DAY','week_k':'WEEK','month_k':'MONTH','quarter_k':'QUARTER','halfyear_k':'HALFYEAR','year_k':'YEAR'}
output=[]
for case in p['cases']:
    stock=sm.get_stock(case['market'].lower()+case['code'])
    if stock.code!=case['code']: raise RuntimeError('Sample security unavailable')
    query=hku.Query(hku.Datetime(case['start']),hku.Datetime(case['end']),getattr(hku.Query,types[case['table']]),hku.Query.NO_RECOVER)
    records=list(stock.get_kdata(query))
    if len(records)!=1: raise RuntimeError('Unexpected sample count: '+case['table']+' '+case['market']+case['code'])
    r=records[0]
    output.append(dict(table=case['table'],market=case['market'],code=case['code'],datetime=str(r.datetime),
                       open=r.open,high=r.high,low=r.low,close=r.close,amount=r.amount,volume=r.volume))
Path(p['out'],'client-rows.json').write_text(json.dumps(output,ensure_ascii=True))
print('CLIENT_PILOT_SAMPLES',len(output),flush=True)
'''


def validate_preflight(report,plan_sha,calendar_sha,class_sha):
    if (report.get('status')!='REAL_CALENDAR_PREFLIGHT_NO_WRITES' or report.get('production_writes') is not False
            or (report.get('plan_sha256'),report.get('calendar_sha256'),report.get('class_sha256'))
               != (plan_sha,calendar_sha,class_sha)):
        raise ValueError('Preflight identity differs')
    results=report.get('results',[])
    if len(results)!=len(SYMBOLS) or [item.get('code') for item in results]!=list(SYMBOLS):
        raise ValueError('Preflight symbols differ')
    return results


def verify_current_preflight(result):
    if result.get('status')!='DAILY_DELIVERY_PREFLIGHT_NO_WRITES' or result.get('production_writes') is not False:
        raise ValueError('Fresh preflight did not complete')
    periods=result.get('periods',[])
    if len(periods)!=12 or {item.get('table') for item in periods}!={table for table,_ in PERIODS}:
        raise ValueError('Unexpected preflight period count')
    for item in periods:
        source=item['source']
        comparison=item.get('comparison',{})
        if (source.get('status')!='ENCODED_NOT_APPROVED' or source.get('other_loss_rows',0)
                or not comparison.get('source_rows')
                or any(comparison.get(key)!=0 for key in ('conflicting_keys','duplicate_rows','target_only_keys'))):
            raise ValueError('Fresh preflight requires review: '+item['table'])


def client_cases(bundles):
    zone=timezone(timedelta(hours=8))
    cases, expected=[],{}
    for code,report,raw in bundles:
        candidates,summary=encode_candidates(report,raw)
        if len(candidates)!=12 or any(item.get('other_loss_rows',0) for item in summary.values()):
            raise ValueError('Unexpected client candidate')
        for table,rows in candidates.items():
            row=rows[-1]
            moment=datetime.fromtimestamp(row['date'],zone)
            end=moment+(timedelta(minutes=1) if table.startswith('min') or table=='hour2_k' else timedelta(days=1))
            cases.append(dict(table=table,market=row['market'],code=row['code'],
                              start=int(moment.strftime('%Y%m%d%H%M')),end=int(end.strftime('%Y%m%d%H%M'))))
            expected.setdefault(table,[]).append(row)
    return cases,expected


def main():
    import fcntl
    import pwd
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--preflight',required=True,type=Path)
    parser.add_argument('--plan-sha256',required=True)
    parser.add_argument('--calendar-sha256',required=True)
    parser.add_argument('--class-sha256',required=True)
    args=parser.parse_args()
    if os.name!='posix' or os.geteuid()!=0: raise RuntimeError('Run on Linux via sudo')
    for value in (args.plan_sha256,args.calendar_sha256,args.class_sha256):
        if not re.fullmatch(r'[0-9a-f]{64}',value): raise ValueError('Invalid digest')
    base=ROOT/'artifacts/historical/hikyuu/terminal_acceptance/daily_real_calendar_preflight'
    preflight=args.preflight
    if (preflight.is_symlink() or preflight.name!='report.json' or preflight.resolve(strict=True)!=preflight
            or preflight.parent.parent!=base or not preflight.parent.name.startswith('preflight_')
            or preflight.stat().st_size>4*1024*1024):
        raise ValueError('Unexpected preflight path')
    prior=json.loads(preflight.read_text(encoding='utf-8'))
    previous=validate_preflight(prior,args.plan_sha256,args.calendar_sha256,args.class_sha256)
    plan_path=PLAN_ROOT/('plan_'+args.plan_sha256+'.json')
    calendar_path=CALENDAR_ROOT/('calendar_'+args.calendar_sha256+'.json')
    for path in (plan_path,calendar_path):
        if path.is_symlink() or path.resolve(strict=True)!=path: raise ValueError('Unexpected evidence path')
    plan=load_plan(plan_path.read_bytes(),args.plan_sha256)
    calendar=load_calendar(calendar_path,args.calendar_sha256,args.plan_sha256,plan['trade_day'])
    bundles=[]
    for code,entry in zip(SYMBOLS,previous):
        folder=preflight.parent/code.replace('.','_')
        digest=entry.get('bundle_sha256')
        if folder.is_symlink() or not folder.is_dir() or not isinstance(digest,str):
            raise ValueError('Pilot bundle unavailable')
        source,raw=load_bundle(folder,digest)
        if (source['code'],source['trade_day']) != (code,plan['trade_day']):
            raise ValueError('Pilot source identity differs')
        bundles.append((code,source,raw,folder,digest))
    cases,expected=client_cases([(code,source,raw) for code,source,raw,_,_ in bundles])
    auth,db=auth_and_db()
    CONTROL.mkdir(mode=0o700,parents=True,exist_ok=True)
    if CONTROL.is_symlink(): raise ValueError('Invalid control path')
    outbase=ROOT/'artifacts/historical/hikyuu/terminal_acceptance/daily_market_production_pilot'
    outbase.mkdir(parents=True,exist_ok=True)
    out=Path(tempfile.mkdtemp(prefix='pilot_',dir=outbase))
    owner=pwd.getpwnam('xuanling')
    os.chown(out,owner.pw_uid,owner.pw_gid)
    results=[]
    with (CONTROL/'worker.lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            print(json.dumps(dict(event='DAILY_PILOT_STARTED',report_directory=str(out))),flush=True)
            for code,source,raw,folder,digest in bundles:
                before=run(db,plan,calendar,folder,digest,'preflight',CONTROL,BASE/'minute-production-writer.lock')
                verify_current_preflight(before)
            print(json.dumps(dict(event='DAILY_PILOT_PREFLIGHT_PASSED',symbols=len(bundles),production_writes=False)),flush=True)
            for code,source,raw,folder,digest in bundles:
                result=run(db,plan,calendar,folder,digest,'execute',CONTROL,BASE/'minute-production-writer.lock')
                results.append(result)
                inserted=0 if result.get('delivery_replay') else sum(
                    item.get('inserted_this_run',0) for item in result.get('periods',[]))
                print(json.dumps(dict(event='DAILY_PILOT_SYMBOL',code=code,status=result['status'],
                                      periods=len(result.get('periods',[])),
                                      inserted_this_run=inserted,delivery_replay=result.get('delivery_replay'),
                                      production_writes=result.get('production_writes_this_delivery'))),flush=True)
                if result['status']!='SYMBOL_VERIFIED':
                    for item in result.get('periods',[]):
                        if item.get('status')!='VERIFIED':
                            print(json.dumps(dict(event='DAILY_PILOT_REVIEW',code=code,period=item)),flush=True)
                    raise ValueError('Pilot requires reconciliation; do not automatically retry: '+code)
            payload=dict(user=auth['usr'],password=auth['pwd'],port=9000,out=str(out),cases=cases)
            proc=subprocess.run(['sudo','-n','-H','-u','xuanling',str(PYTHON),'-c',CLIENT],
                                input=json.dumps(payload),capture_output=True,text=True,timeout=300)
            log=(proc.stdout+proc.stderr).replace(auth['pwd'],'[REDACTED]') if auth.get('pwd') else proc.stdout+proc.stderr
            (out/'client.log').write_text(log,encoding='utf-8')
            if proc.returncode: raise ValueError('Client readback failed; do not automatically retry')
            actual=json.loads((out/'client-rows.json').read_text(encoding='utf-8'))
            compare_client(expected,actual)
            writes=[item.get('production_writes_this_delivery') for item in results]
            written='UNKNOWN' if 'UNKNOWN' in writes else any(writes)
            summary=dict(status='DAILY_MARKET_PILOT_CLIENT_VERIFIED',symbols=list(SYMBOLS),
                         periods_per_symbol=12,client_sample_rows=len(actual),production_writes=written,
                         volume_policy='SOURCE_UNCHANGED',cache_deleted=False,schedule_enabled=False,
                         historical_asof_verified=False,results=results)
            (out/'report.json').write_text(json.dumps(summary,sort_keys=True,indent=2),encoding='utf-8')
            print(json.dumps(dict(status=summary['status'],symbols=len(SYMBOLS),client_sample_rows=len(actual),
                                  production_writes=written,cache_deleted=False,schedule_enabled=False,
                                  historical_asof_verified=False,report=str(out/'report.json'))),flush=True)
        finally:
            fcntl.flock(lock,fcntl.LOCK_UN)


if __name__=='__main__':main()
