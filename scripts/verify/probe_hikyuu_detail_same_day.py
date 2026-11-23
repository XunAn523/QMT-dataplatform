"""Sample same-day TDX detail after 15:30; never access or write a database."""
import argparse
from collections import Counter
import datetime as dt
import hashlib
import json
from pathlib import Path
import sys
import tempfile
from zoneinfo import ZoneInfo

from probe_hikyuu_detail_market_day import capture,save
from review_hikyuu_detail_mapping import canonical,read,sha,verify_receipt

ROOT=Path(__file__).resolve().parents[2]
BASE=ROOT/'artifacts/historical/hikyuu/migration_20240307'
PARENT=BASE/'detail_same_day_readiness'
SAMPLES=(('EQUITY','SH','600030'),('EQUITY','SZ','000001'),('EQUITY','BJ','920799'),
         ('INDEX','SH','000001'),('INDEX','SZ','399001'),('INDEX','BJ','899050'),
         ('FUND','SH','510300'),('FUND','SZ','159915'))


def plan_for(day):
    files=(Path(__file__),Path(__file__).with_name('probe_hikyuu_detail_market_day.py'),
           Path(__file__).with_name('probe_hikyuu_detail_feasibility.py'))
    return dict(day=day,samples=[dict(kind=k,market=m,code=c) for k,m,c in SAMPLES],
                code_sha256={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in files})


def compare_runs(old,new,day,plan_sha):
    earlier,latest=read(old/'report.json'),read(new/'report.json')
    if (earlier.get('status')!='TDX_DETAIL_SAME_DAY_SAMPLED_NO_WRITES'
            or earlier.get('day')!=day or earlier.get('plan_sha256')!=plan_sha
            or earlier.get('errors') or latest.get('errors')):
        raise ValueError('Previous snapshot is not a complete matching observation')
    first=dt.datetime.fromisoformat(earlier['started_at'])
    second=dt.datetime.fromisoformat(latest['started_at'])
    if first.tzinfo is None or second.tzinfo is None or (second-first).total_seconds()<600:
        raise ValueError('Snapshots must start at least ten minutes apart')
    results=[]
    for kind,market,code in SAMPLES:
        identity=market+code
        a,one=verify_receipt(old/identity/str(day),plan_sha,identity,day)
        b,two=verify_receipt(new/identity/str(day),plan_sha,identity,day)
        if a['kind']!=kind or b['kind']!=kind: raise ValueError('Sample kind changed')
        results.append(dict(identity=identity,kind=kind,
            timeline_equal=one['TIMELINE']==two['TIMELINE'],
            transaction_equal=one['TRANSACTION']==two['TRANSACTION'],
            day_reference_equal=one['DAY_reference']==two['DAY_reference'],
            timeline_rows=[len(one['TIMELINE']),len(two['TIMELINE'])],
            transaction_rows=[len(one['TRANSACTION']),len(two['TRANSACTION'])]))
    return dict(elapsed_seconds=int((second-first).total_seconds()),samples=results,
                unchanged_samples=sum(r['timeline_equal'] and r['transaction_equal'] and r['day_reference_equal'] for r in results))


def run(day,output,connect,compare=None,now=None):
    now=now or dt.datetime.now(ZoneInfo('Asia/Shanghai'))
    if now.tzinfo is None or now.date()!=day or now.time()<dt.time(15,30):
        raise ValueError('Sample only the current Shanghai date at or after 15:30')
    day_int=int(day.strftime('%Y%m%d'))
    plan=plan_for(day_int)
    plan_sha=sha(canonical(plan))
    save(output/'plan.json',plan)
    errors=[]
    summaries=[]
    for kind,market,code in SAMPLES:
        identity=market+code
        try:
            receipt,_=capture(output/identity/str(day_int),dict(kind=kind,market=market,code=code),day_int,plan_sha,connect)
            summaries.append(dict(identity=identity,kind=kind,
                datasets={d:dict(status=receipt['datasets'][d]['status'],rows=receipt['datasets'][d]['shape']['rows'],
                                 flags=receipt['datasets'][d]['flags']) for d in ('TIMELINE','TRANSACTION')},
                day_reference_status=receipt['day_reference_status']))
        except Exception as exc:
            errors.append(dict(identity=identity,error_type=type(exc).__name__))
        print(json.dumps(dict(phase='SAMPLING_TDX_SAME_DAY',identity=identity,errors=len(errors))),flush=True)
    report=dict(status='TDX_DETAIL_SAME_DAY_SAMPLED_NO_WRITES' if not errors else 'TDX_DETAIL_SAME_DAY_INCOMPLETE_NO_WRITES',
                production_writes=False,day=day_int,started_at=now.isoformat(),sample_identities=len(SAMPLES),
                plan_sha256=plan_sha,samples=summaries,errors=errors,comparison=None,
                limitations='Eight samples only, not market-wide readiness, completeness or L2 certification; '
                            'stable observations do not prove no later changes. No database was accessed.')
    save(output/'report.json',report)
    if compare is not None and not errors:
        report['comparison']=compare_runs(compare,output,day_int,plan_sha)
    return report


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--day',required=True,type=dt.date.fromisoformat)
    parser.add_argument('--compare-directory',type=Path)
    args=parser.parse_args()
    PARENT.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=PARENT)).resolve()
    if args.compare_directory:
        other=args.compare_directory.resolve()
        if other.parent!=PARENT.resolve() or not other.is_dir(): parser.error('Previous snapshot must be under '+str(PARENT))
    else: other=None
    print(json.dumps(dict(phase='STARTING_READ_ONLY_SAME_DAY_PROBE',report_directory=str(output))),flush=True)
    try:
        sys.path.insert(0,str(ROOT/'historical/hikyuu/migration'))
        from hikyuu_daily_incremental import connect_tdx
        result=run(args.day,output,connect_tdx,other)
    except Exception as exc:
        result=dict(status='TDX_DETAIL_SAME_DAY_PROBE_STOPPED_NO_WRITES',production_writes=False,
                    error_type=type(exc).__name__,error=str(exc))
    result['report_directory']=str(output)
    save(output/'report.json',result)
    print(canonical(result).decode(),flush=True)
    if result.get('errors') or result.get('error'): raise SystemExit(1)


if __name__=='__main__': main()
