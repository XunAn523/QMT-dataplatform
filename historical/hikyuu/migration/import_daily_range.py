"""Bounded, resumable QMT daily batches. No schema changes or deletion."""
import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import sys
import time
import uuid
from zoneinfo import ZoneInfo

from first_batch_rehearsal import load_batch
from import_first_daily_batch import Database, SOURCE_SQL, SELECT_ROWS, canonical, durable_json, should_send
from prepare_first_daily_batch import assemble
from reviewed_source_quality import verify_reviewed_rows
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON, WORKER, compare_client


def dates(start, end, continuous=False):
    first, last = dt.date.fromisoformat(start), dt.date.fromisoformat(end)
    if first < dt.date(2024,3,8) or last > dt.date(2026,10,9) or last < first or (not continuous and (last-first).days >= 31):
        raise ValueError('Require 2024-03-08..2026-10-09, at most 31 calendar days per run')
    return [(first+dt.timedelta(days=i)).isoformat() for i in range((last-first).days+1)]


def digest(rows):
    return hashlib.sha256(''.join(json.dumps(r,ensure_ascii=False)+'\n' for r in rows).encode()).hexdigest()


def target_state(target, candidates):
    if not target: return 'EMPTY'
    return 'EXACT' if canonical(target)==canonical(candidates) else 'CONFLICT'


def process_day(db, auth, day, root, saved_ddl, client=None):
    epoch = int(dt.datetime.combine(dt.date.fromisoformat(day),dt.time(),ZoneInfo('Asia/Shanghai')).timestamp())
    control = root / day
    control.mkdir(exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='run_',dir=control))
    report = dict(date=day,status='PRECHECK',insert_sent_this_run=False,report_directory=str(out))
    try:
        ddl_sql = "SELECT database,name,engine,create_table_query FROM system.tables WHERE database='hku_data' AND name='day_k'"
        if db.rows(ddl_sql)!=saved_ddl: raise ValueError('Target DDL changed')
        if int(db.rows("SELECT count() AS n FROM system.mutations WHERE database='hku_data' AND table='day_k' AND NOT is_done")[0]['n']):
            raise ValueError('Pending daily mutation')
        sql = SOURCE_SQL.replace('2024-03-07',day)
        source = db.rows(sql)
        durable_json(out/'source.json',source)
        report.update(source_rows=len(source),source_sha256=digest(source))
        if not source:
            if (control/'insert-attempt.json').exists() or (control/'completed.json').exists():
                raise ValueError('Previously attempted day has lost its published source')
            report['status']='NO_PUBLISHED_SOURCE'
            return report
        stocks = db.rows('SELECT market,code,type FROM hku_base.stock ORDER BY market,code')
        durable_json(out/'stock-snapshot.json',stocks)
        approved, quality_evidence = verify_reviewed_rows(source)
        durable_json(out/'source-quality-evidence.json',quality_evidence)
        report['reviewed_discrepancy_rows']=len(quality_evidence)
        candidates, held, _, rounding = assemble(source,stocks,[],day=day,approved_reviews=approved)
        durable_json(out/'candidates.json',candidates)
        durable_json(out/'held.json',held)
        report.update(candidate_rows=len(candidates),held_rows=len(held),rounding=rounding,candidate_sha256=digest(candidates))
        if held or not candidates: raise ValueError('Held source rows require review; no partial-day import')
        if client is not None: client.validate_symbols(candidates)
        day_sql = SELECT_ROWS.replace(' ORDER BY',f' WHERE date >= toDateTime({epoch}) AND date < toDateTime({epoch+86400}) ORDER BY')
        before = canonical(db.rows(day_sql))
        durable_json(out/'target-day-before.json',before)
        state = target_state(before,candidates)
        marker = control/'insert-attempt.json'
        if marker.exists():
            previous=json.loads(marker.read_text())
            if previous['candidate_sha256']!=digest(candidates):
                raise ValueError('Source conversion changed since previous send')
        send = should_send(state,marker.exists())
        if digest(db.rows(sql))!=digest(source): raise ValueError('Source changed during preparation')
        if db.rows('SELECT market,code,type FROM hku_base.stock ORDER BY market,code')!=stocks:
            raise ValueError('Stock metadata changed during preparation')
        if send:
            if canonical(db.rows(day_sql))!=before: raise ValueError('Concurrent target change')
            query_id='hikyuu-daily-'+day+'-'+uuid.uuid4().hex
            durable_json(marker,dict(query_id=query_id,candidate_sha256=digest(candidates),
                source_sha256=digest(source),status='SEND_PENDING_OR_ATTEMPTED',report_directory=str(out)))
            report.update(status='INSERT_ATTEMPTED',query_id=query_id,insert_sent_this_run=True)
            durable_json(out/'report.json',report)
            print(day, 'inserting',len(candidates),'rows',flush=True)
            db.insert_once(candidates,query_id)
        after=canonical(db.rows(day_sql))
        durable_json(out/'target-day-after.json',after)
        if after!=canonical(candidates): raise ValueError('SQL reconciliation failed; never blindly retry')
        if db.rows(ddl_sql)!=saved_ddl: raise ValueError('DDL changed during batch')
        report['status']='SQL_VERIFIED'
        durable_json(out/'report.json',report)
        start=int(day.replace('-','')+'0000')
        end=int((dt.date.fromisoformat(day)+dt.timedelta(days=1)).strftime('%Y%m%d')+'0000')
        payload=dict(host=db.host,port=9000,user=auth['usr'],password=auth['pwd'],out=str(out),
            symbols=[[r['market'],r['code']] for r in candidates],tables=['day_k'],start=start,end=end)
        if client is None:
            worker=subprocess.run([str(PYTHON),'-c',WORKER],input=json.dumps(payload),text=True,capture_output=True,timeout=300)
            log=worker.stdout+worker.stderr
            if auth['pwd']: log=log.replace(auth['pwd'],'[REDACTED]')
            (out/'client.log').write_text(log)
            if worker.returncode: raise ValueError('Client verification failed after SQL success')
        else:
            client.read(payload)
        actual=json.loads((out/'client-rows.json').read_text())
        compare_client({'day_k':candidates},actual)
        report.update(status='IMPORTED_AND_VERIFIED' if send else 'ALREADY_PRESENT_AND_VERIFIED',client_rows=len(actual))
        durable_json(control/'completed.json',report)
        return report
    except Exception as exc:
        report['last_successful_stage']=report['status']
        report['status']='STOPPED_REQUIRES_REVIEW'
        error=str(exc)
        if auth['pwd']: error=error.replace(auth['pwd'],'[REDACTED]')
        report['error']=error
        raise
    finally:
        durable_json(out/'report.json',report)
        print(json.dumps(report,ensure_ascii=False),flush=True)


def main():
    import fcntl
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--start',required=True)
    parser.add_argument('--end',required=True)
    parser.add_argument('--continuous',action='store_true')
    parser.add_argument('--auth-stdin',action='store_true',help='Receive credentials from launcher pipe only')
    parser.add_argument('--job-dir',type=Path)
    args=parser.parse_args()
    days=dates(args.start,args.end,args.continuous)
    receipt=json.loads((BASE/'first_daily_production_20240307/run_c_m9c_vw/report.json').read_text())
    if receipt.get('status')!='IMPORTED_AND_VERIFIED' or receipt.get('client_rows')!=5251:
        raise ValueError('First-day production receipt required')
    _,snapshot,_=load_batch(BASE)
    saved_ddl=[r for r in snapshot if r['database']=='hku_data' and r['name']=='day_k']
    auth=json.loads(sys.stdin.readline()) if args.auth_stdin else json.loads(subprocess.check_output(['sudo','-n','python3','-c',READER],text=True))
    db=Database(auth)
    if db.rows('SELECT timezone() AS tz')[0]['tz']!='Asia/Shanghai': raise ValueError('Timezone mismatch')
    root=BASE/'daily_production'
    root.mkdir(exist_ok=True)
    # Share the already deployed first-day writer lock as well.
    with (BASE/'first_daily_production_20240307/writer.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        results=[]
        started=time.monotonic()
        client=None
        try:
            if args.continuous:
                from persistent_daily_client import DailyClient
                client_out=args.job_dir or Path(tempfile.mkdtemp(prefix='daily_client_',dir=root))
                client=DailyClient(PYTHON,auth,db.host,db.rows('SELECT market,code FROM hku_base.stock ORDER BY market,code'),client_out)
            for day in days:
                if args.job_dir:
                    durable_json(args.job_dir/'progress.json',dict(status='RUNNING',current_date=day,
                        last_completed_date=results[-1]['date'] if results else None,
                        completed_calendar_dates=len(results),requested_calendar_dates=len(days),
                        elapsed_seconds=round(time.monotonic()-started,1)))
                results.append(process_day(db,auth,day,root,saved_ddl,client))
                if args.job_dir:
                    durable_json(args.job_dir/'progress.json',dict(status='RUNNING',last_completed_date=day,
                        completed_calendar_dates=len(results),requested_calendar_dates=len(days),
                        verified_days=sum(r['status'] in ('IMPORTED_AND_VERIFIED','ALREADY_PRESENT_AND_VERIFIED') for r in results),
                        new_rows=sum(r.get('candidate_rows',0) for r in results if r['insert_sent_this_run']),
                        elapsed_seconds=round(time.monotonic()-started,1)))
        finally:
            if client is not None: client.close()
            summary=dict(start=args.start,end=args.end,completed_calendar_dates=len(results),
                requested_calendar_dates=len(days),new_rows=sum(r.get('candidate_rows',0) for r in results if r['insert_sent_this_run']),
                verified_days=sum(r['status'] in ('IMPORTED_AND_VERIFIED','ALREADY_PRESENT_AND_VERIFIED') for r in results),
                no_source_dates=[r['date'] for r in results if r['status']=='NO_PUBLISHED_SOURCE'],
                status='RANGE_FINISHED' if len(results)==len(days) else 'RANGE_STOPPED',
                report_root=str(root),limitations='No-source dates are not proof of holidays. Cooperative lock only. This run covers daily equities only.')
            durable_json(root/('range-'+args.start+'-'+args.end+'.json'),summary)
            if args.job_dir:
                summary['elapsed_seconds']=round(time.monotonic()-started,1)
                durable_json(args.job_dir/'progress.json',summary)
            print(json.dumps(summary,ensure_ascii=False,indent=2),flush=True)


if __name__=='__main__': main()
