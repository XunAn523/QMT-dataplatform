"""Run verified QMT 1m/5m imports by date; stop at the first unsafe day."""
import argparse
import datetime as dt
import json
from pathlib import Path
import sys
import time

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB, PERIODS, process, source, validated_day
from test_qmt_isolated import BASE

END = '2026-10-09'
FIRST = {'5m': 252048, '1m': 1254405}


def dates(start, end):
    first,last=dt.date.fromisoformat(validated_day(start)),dt.date.fromisoformat(validated_day(end))
    if first<dt.date(2024,3,8) or last<first: raise ValueError('Range starts after verified first day')
    return [(first+dt.timedelta(days=i)).isoformat() for i in range((last-first).days+1)]


def first_day_gate(db):
    for period,rows in FIRST.items():
        receipt=BASE/'minute_production'/period/'2024-03-07'/'completed.json'
        if not receipt.is_file(): raise ValueError('Missing first-day receipt: '+period)
        saved=json.loads(receipt.read_text())
        if saved.get('status')!='IMPORTED_AND_VERIFIED' or saved.get('source_rows')!=rows:
            raise ValueError('First-day receipt mismatch: '+period)
        table='min_k' if period=='1m' else 'min5_k'
        actual=db.rows(f"SELECT count() AS rows FROM hku_data.{table} WHERE date>=toDateTime('2024-03-07 00:00:00') AND date<toDateTime('2024-03-08 00:00:00')",target_scan=True)[0]['rows']
        if int(actual)!=rows: raise ValueError('First-day target count changed: '+period)


def run(db, auth, days, job_dir):
    first_day_gate(db)
    completed=[]
    no_source=[]
    started=time.monotonic()
    progress=Path(job_dir)/'progress.json'
    total=len(days)*2
    current_date=None
    current_period=None
    try:
        for day in days:
            current_date=day
            current_period=None
            # Published daily source identifies expected trading dates. Missing
            # minute data on an expected day is a blocker, not a holiday.
            daily=int(db.rows('SELECT count() AS rows FROM '+source('qmt_kline_1d_raw',day))[0]['rows'])
            if daily==0:
                minute_counts={period:int(db.rows('SELECT count() AS rows FROM '+source(table,day))[0]['rows'])
                               for period,(table,_) in PERIODS.items()}
                if any(minute_counts.values()):
                    raise ValueError('Minute data exists without published daily source: '+json.dumps(minute_counts))
                no_source.append(day)
                durable_json(progress,dict(status='RUNNING',current_date=day,current_period=None,
                    completed_pairs=len(completed),requested_pairs=total,no_source_dates=no_source,
                    new_rows=sum(r['source_rows'] for r in completed if r['insert_sent_this_run']),
                    elapsed_seconds=round(time.monotonic()-started,1)))
                print(json.dumps(dict(date=day,status='NO_PUBLISHED_DAILY_SOURCE'),ensure_ascii=False),flush=True)
                continue
            for period in ('5m','1m'):
                current_period=period
                durable_json(progress,dict(status='RUNNING',current_date=day,current_period=period,
                    completed_pairs=len(completed),requested_pairs=total,no_source_dates=no_source,
                    new_rows=sum(r['source_rows'] for r in completed if r['insert_sent_this_run']),
                    elapsed_seconds=round(time.monotonic()-started,1)))
                completed.append(process(db,auth,period,day))
                durable_json(progress,dict(status='RUNNING',last_completed_date=day,
                    last_completed_period=period,completed_pairs=len(completed),requested_pairs=total,
                    no_source_dates=no_source,
                    new_rows=sum(r['source_rows'] for r in completed if r['insert_sent_this_run']),
                    elapsed_seconds=round(time.monotonic()-started,1)))
    finally:
        summary=dict(start=days[0],end=days[-1],completed_pairs=len(completed),
            requested_pairs=total,no_source_dates=no_source,
            new_rows=sum(r['source_rows'] for r in completed if r['insert_sent_this_run']),
            verified_pairs=sum(r['status'] in ('IMPORTED_AND_VERIFIED','ALREADY_PRESENT_AND_VERIFIED') for r in completed),
            status='RANGE_FINISHED' if len(completed)+2*len(no_source)==total else 'RANGE_STOPPED',
            stopped_at=dict(date=current_date,period=current_period) if len(completed)+2*len(no_source)!=total else None,
            elapsed_seconds=round(time.monotonic()-started,1),
            note='No-source dates come from published QMT daily absence; independent calendar acceptance remains open.')
        durable_json(progress,summary)
        print(json.dumps(summary,ensure_ascii=False),flush=True)


def main():
    import fcntl
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--start',default='2024-03-08')
    parser.add_argument('--end',default=END)
    parser.add_argument('--auth-stdin',action='store_true')
    parser.add_argument('--job-dir',type=Path,required=True)
    args=parser.parse_args()
    days=dates(args.start,args.end)
    if not args.auth_stdin: raise ValueError('Credentials must arrive on the launcher pipe')
    auth=json.loads(sys.stdin.readline())
    db=MinuteDB(auth)
    with (BASE/'minute-production-writer.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        run(db,auth,days,args.job_dir)


if __name__=='__main__': main()
