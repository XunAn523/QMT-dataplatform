"""Linux child-process kill and lock rehearsal on disposable ClickHouse only.

Kills only child Popen objects created here. Never stops an existing service.
Not a ClickHouse crash, host reboot, cross-host lock or in-flight INSERT test.
"""
import argparse
from collections import Counter,defaultdict
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import urllib.parse

from probe_hikyuu_detail_write_recovery import callbacks,reconcile,summarize
from probe_hikyuu_detail_captured_sample import prepare
from probe_hikyuu_detail_isolated import main as run_isolated
from probe_hikyuu_detail_market_day import save


def validate_endpoint(payload):
    url=urllib.parse.urlsplit(payload['url'])
    if (url.scheme!='http' or url.hostname!='127.0.0.1' or url.port is None
            or url.port in (8123,9000) or url.username or url.password or url.query or url.fragment
            or url.path not in ('','/') or payload['user']!='probe'):
        raise ValueError('Worker accepts only the isolated loopback probe endpoint')


def worker():
    payload=json.load(sys.stdin)
    result=dict(database_requests_started=False)
    try:
        validate_endpoint(payload)
        import fcntl
        lockfile=Path(payload['lock'])
        with lockfile.open('a') as guard:
            try:
                fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:
                print(json.dumps(dict(status='LOCK_BUSY_NO_DB_REQUESTS',database_requests_started=False)),flush=True)
                return 75
            sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'historical/hikyuu/migration'))
            from test_qmt_isolated import Connection
            db=Connection(payload['url'],payload['user'],payload['password'],False)
            counts=Counter()
            for index,unit in enumerate(payload['units']):
                table,rows=unit['table'],unit['rows']
                get,put=callbacks(db,table,rows)
                directory=Path(payload['work'])/(table+'_'+rows[0]['market']+rows[0]['code'])
                def hold(stage):
                    save(Path(payload['marker']),dict(pid=os.getpid(),stage=stage))
                    while True: time.sleep(.2)
                def insert(values):
                    if index==0 and payload.get('stop_at')=='before_insert': hold('INTENT_BEFORE_INSERT')
                    put(values)
                def inserted():
                    if index==0 and payload.get('stop_at')=='after_insert': hold('INSERT_ACKNOWLEDGED_BEFORE_RECEIPT')
                result['database_requests_started']=True
                counts[reconcile(rows,get,insert,directory,inserted)]+=1
            result.update(status='RECONCILED',counts=dict(counts))
        print(json.dumps(result),flush=True)
        return 0
    except Exception as exc:
        message=str(exc)
        if payload.get('password'): message=message.replace(payload['password'],'[REDACTED]')
        result.update(status='WORKER_REVIEW_REQUIRED',error_type=type(exc).__name__,error=message)
        print(json.dumps(result),flush=True)
        return 2


def wait_marker(process,path,stage,timeout=40):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        if path.exists():
            marker=json.loads(path.read_text())
            if marker!={'pid':process.pid,'stage':stage}: raise ValueError('Unexpected child marker')
            if process.poll() is not None: raise RuntimeError('Child exited after marker')
            return
        if process.poll() is not None: raise RuntimeError('Child exited before checkpoint; inspect log')
        time.sleep(.1)
    raise TimeoutError('Child checkpoint timeout')


def kill_owned(process):
    if process.poll() is None: process.kill()
    return process.wait(timeout=15)


def launch_held(payload,log):
    # Secret travels over stdin; argv contains only this script and --worker.
    process=subprocess.Popen([sys.executable,'-u',str(Path(__file__).resolve()),'--worker'],
        stdin=subprocess.PIPE,stdout=log,stderr=subprocess.STDOUT,text=True)
    try:
        process.stdin.write(json.dumps(payload))
        process.stdin.close()
        return process
    except BaseException:
        kill_owned(process)
        raise


def run_worker(payload,out,label,expected_code=0):
    value=subprocess.run([sys.executable,'-u',str(Path(__file__).resolve()),'--worker'],
        input=json.dumps(payload),capture_output=True,text=True,timeout=300)
    (out/(label+'.log')).write_text((value.stdout+value.stderr).replace(payload['password'],'[REDACTED]'))
    lines=[line for line in value.stdout.splitlines() if line.startswith('{')]
    if value.returncode!=expected_code or not lines: raise RuntimeError('Worker failed: '+label)
    return json.loads(lines[-1])


def exercise(db,expected,out):
    if db.readonly: raise ValueError('Readonly connection cannot run scratch test')
    units=[]
    for table,rows in expected.items():
        grouped=defaultdict(list)
        for row in rows: grouped[(row['market'],row['code'])].append(row)
        units.extend(dict(table=table,rows=values) for _,values in sorted(grouped.items()))
    work=out/'process-recovery'
    work.mkdir()
    payload=dict(url=db.url,user=db.user,password=db.password,units=units,work=str(work),
                 lock=str(work/'publisher.lock'),marker=str(work/'after-insert.json'),stop_at='after_insert')
    validate_endpoint(payload)
    first=units[0]
    receipt=work/(first['table']+'_'+first['rows'][0]['market']+first['rows'][0]['code'])/'receipt.json'
    with (work/'killed-after-insert.log').open('w') as log:
        process=launch_held(payload,log)
        try:
            wait_marker(process,Path(payload['marker']),'INSERT_ACKNOWLEDGED_BEFORE_RECEIPT')
            if receipt.exists(): raise AssertionError('Receipt already exists before kill')
            contender=run_worker({**payload,'stop_at':None},work,'contender',75)
            if contender!={'status':'LOCK_BUSY_NO_DB_REQUESTS','database_requests_started':False}:
                raise ValueError('Contending worker did not stop before database access')
        finally:
            killed=kill_owned(process)
    if killed!=-9: raise ValueError('Expected actual Linux SIGKILL')
    normal={**payload,'stop_at':None}
    resumed=run_worker(normal,work,'resumed')
    if resumed['counts']!={'REUSED':1,'INSERTED':len(units)-1}: raise ValueError('Wrong post-kill reconciliation')
    replay=run_worker(normal,work,'replayed')
    if replay['counts']!={'REUSED':len(units)}: raise ValueError('Replay unexpectedly inserted')
    # A separate scratch table tests a kill after intent but before issuing INSERT.
    source=next(u['rows'] for u in units if u['table']=='transdata')
    db.query('CREATE TABLE hku_data.recovery_partial AS hku_data.transdata')
    pending=work/'pending-empty'
    pending.mkdir()
    before={**normal,'work':str(pending),'units':[dict(table='recovery_partial',rows=source)],
            'marker':str(pending/'before-insert.json'),'stop_at':'before_insert'}
    with (pending/'killed-before-insert.log').open('w') as log:
        process=launch_held(before,log)
        try:
            wait_marker(process,Path(before['marker']),'INTENT_BEFORE_INSERT')
        finally:
            killed_before=kill_owned(process)
    if killed_before!=-9: raise ValueError('Expected SIGKILL before insert')
    refused=run_worker({**before,'stop_at':None},pending,'refused',2)
    if 'empty target requires review' not in refused.get('error',''):
        raise ValueError('Pending-empty case was not safely refused')
    get,_=callbacks(db,'recovery_partial',source)
    if get(): raise ValueError('Pending-empty retry wrote rows')
    return dict(actual_child_sigkill_tested=True,post_insert_killed_exit_code=killed,
        pre_insert_killed_exit_code=killed_before,contender=contender,resume=resumed['counts'],
        replay=replay['counts'],pending_empty='BLOCKED_WITHOUT_INSERT',
        same_host_cooperative_lock_verified=True,clickhouse_crash_tested=False,
        in_flight_insert_kill_tested=False,cross_host_concurrency_tested=False,production_ready=False)


def main():
    if sys.argv[1:]==['--worker']: raise SystemExit(worker())
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',required=True,type=Path)
    parser.add_argument('--continuity-directory',required=True,type=Path)
    args=parser.parse_args()
    case=prepare(args.source_directory.resolve())
    case['evidence']['continuity_review']=summarize(args.continuity_directory.resolve())
    case['publish_probe']=exercise
    run_isolated(case)


if __name__=='__main__': main()
