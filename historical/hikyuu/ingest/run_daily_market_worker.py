"""Receive daily bundles and publish per-symbol results; no timer is installed."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import time
from historical.hikyuu.ingest.daily_http_transport import DailyHTTPTransport

from historical.hikyuu.ingest.daily_market_run_plan import load_plan
from historical.hikyuu.ingest.daily_market_calendar_bundle import load as load_calendar
from historical.hikyuu.ingest.run_daily_market_delivery import (
    BASE, CALENDAR_ROOT, CONTROL, PLAN_ROOT, RUN_ROOT, auth_and_db, run,
)
from historical.hikyuu.ingest.run_terminal_minute_worker import atomic_notice

STOP=False


def pending(incoming,plan,seen):
    """Discover sealed bundles and put available holdings ahead of other securities."""
    if incoming.is_symlink(): raise ValueError('Invalid incoming directory')
    if not incoming.is_dir(): return []
    universe={r['symbol'] for r in plan['securities']}
    holdings={code:index for index,code in enumerate(plan['holdings'])}
    result=[]
    for folder in incoming.glob('sample_*'):
        if folder.name in seen or folder.is_symlink() or not folder.is_dir(): continue
        if not re.fullmatch(r'sample_[0-9a-f]{24}',folder.name): continue
        path=folder/'bundle.json'
        if path.is_symlink() or not path.is_file() or path.stat().st_size>65536: continue
        payload=path.read_bytes()
        digest=hashlib.sha256(payload).hexdigest()
        if folder.name != 'sample_'+digest[:24]: continue
        try: meta=json.loads(payload)
        except (ValueError,TypeError): continue
        code=meta.get('code')
        if (meta.get('schema')!='terminal-daily-market-bundle-v1' or code not in universe
                or meta.get('trade_day')!=plan['trade_day']): continue
        result.append(dict(code=code,folder=folder,bundle_sha256=digest))
    return sorted(result,key=lambda row:(0,holdings[row['code']]) if row['code'] in holdings else (1,row['code']))


def notice(result,plan_sha,bundle_sha):
    status=result.get('status')
    if status not in ('SYMBOL_VERIFIED','SYMBOL_PARTIAL_REQUIRES_REVIEW','SYMBOL_REQUIRES_REVIEW'):
        raise ValueError('Daily result is not final')
    outcomes=[item.get('production_writes',False) for item in result.get('periods',[])]
    written='UNKNOWN' if ('UNKNOWN' in outcomes or result.get('production_writes') == 'UNKNOWN') else any(outcomes)
    value = dict(schema='terminal-daily-symbol-result-v1',status=status,plan_sha256=plan_sha,
                calendar_evidence_sha256=result.get('calendar_evidence_sha256'),bundle_sha256=bundle_sha,code=result['code'],
                trade_day=result['trade_day'],phase=result.get('phase'),periods=result.get('periods',[]),
                error_type=result.get('error_type'),
                production_writes=written,
                cache_cleanup_authorized=False)
    if result.get('source_attempt') is not None:
        value['source_attempt']=result['source_attempt']
    if result.get('suspension_evidence') is not None:
        value['suspension_evidence']=result['suspension_evidence']
    return value


def publish_durable_notice(directory,digest,value):
    """Keep an immutable pre-upgrade suspension ACK unchanged on replay."""
    path=directory/(digest+'.json')
    if value.get('suspension_evidence') is not None and (path.exists() or path.is_symlink()):
        if path.is_symlink() or not path.is_file() or path.stat().st_size>65536:
            raise ValueError('Invalid existing notice')
        previous=json.loads(path.read_bytes())
        without_evidence={k:v for k,v in value.items() if k!='suspension_evidence'}
        if previous==without_evidence:
            value=previous
    atomic_notice(directory,digest,value)
    return value


def activity(result):
    """Report current invocation counts without changing stable replay receipts."""
    if result.get('delivery_replay'):
        return dict(inserted_this_run=0,mutations_this_run=0,delivery_replay=True)
    periods=result.get('periods',[])
    return dict(inserted_this_run=sum(item.get('inserted_this_run',0) for item in periods),
                mutations_this_run=sum(item.get('mutations_this_run',0) for item in periods),
                delivery_replay=False)


def select_batch(queue,plan,phase):
    if phase == 'all': return queue[:32]
    if phase != 'remaining': raise ValueError('Invalid worker phase')
    holdings=set(plan['holdings'])
    return [item for item in queue if item['code'] not in holdings][:32]


def main():
    import fcntl
    global STOP
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-sha256',required=True)
    parser.add_argument('--calendar-sha256',required=True)
    parser.add_argument('--mode',choices=('preflight','execute'),default='preflight')
    parser.add_argument('--phase',choices=('all','remaining'),default='all')
    parser.add_argument('--poll-seconds',type=int,default=2)
    parser.add_argument('--workers',type=int,choices=range(1,9),default=1)
    args=parser.parse_args()
    if os.name!='posix' or os.geteuid()!=0: raise RuntimeError('Run on Linux via sudo')
    if any(not re.fullmatch(r'[0-9a-f]{64}',value) for value in (args.plan_sha256,args.calendar_sha256)):
        raise ValueError('Invalid input digest')
    if not 1<=args.poll_seconds<=60: raise ValueError('Invalid poll interval')
    plan_path=PLAN_ROOT/('plan_'+args.plan_sha256+'.json')
    calendar_path=CALENDAR_ROOT/('calendar_'+args.calendar_sha256+'.json')
    incoming=RUN_ROOT/('run_'+args.plan_sha256)/'hikyuu_terminal_samples'
    acknowledgements=RUN_ROOT/('run_'+args.plan_sha256)/'hikyuu_terminal_daily_results'
    for path in (plan_path,calendar_path):
        if path.is_symlink() or path.resolve(strict=True)!=path: raise ValueError('Unexpected delivery path')
    if RUN_ROOT.is_symlink() or (RUN_ROOT.exists() and RUN_ROOT.resolve(strict=True)!=RUN_ROOT):
        raise ValueError('Unexpected delivery root')
    if not plan_path.is_file() or plan_path.stat().st_size>4*1024*1024: raise ValueError('Invalid daily plan')
    plan=load_plan(plan_path.read_bytes(),args.plan_sha256)
    calendar=load_calendar(calendar_path,args.calendar_sha256,args.plan_sha256,plan['trade_day'])
    CONTROL.mkdir(mode=0o700,parents=True,exist_ok=True)
    if CONTROL.is_symlink(): raise ValueError('Invalid control path')
    auth,db=auth_and_db()
    transport=DailyHTTPTransport()
    db.transport=transport.open
    def stop(*_):
        global STOP
        STOP=True
    signal.signal(signal.SIGTERM,stop)
    signal.signal(signal.SIGINT,stop)
    seen=set()
    packed_inspected=set()
    snapshot=None
    from historical.hikyuu.ingest.daily_packed_delivery import PackedInbox, materialize
    packed_inbox=PackedInbox(plan,lambda value:print(json.dumps(value,ensure_ascii=True),flush=True))
    def prepare_item(item):
        if 'packed' in item:
            folder=materialize(item['packed'],incoming,plan)
            if folder!=item['folder']: raise ValueError('Prepared bundle identity differs')
    def tick():
        if snapshot is not None: snapshot.flush_if_due()
    def publish_notice(directory,digest,data):
        published=publish_durable_notice(directory,digest,data)
        if snapshot is not None: snapshot.add(digest,published)
        return published
    def discover(incoming, plan, seen):
        tick()
        from historical.hikyuu.ingest.daily_packed_delivery import discover_packed
        if incoming.exists():
            if incoming.is_symlink() or incoming.resolve(strict=True)!=incoming:
                raise ValueError('Unexpected incoming path')
            if args.workers==1:
                discover_packed(incoming,plan,packed_inspected,
                    lambda value:print(json.dumps(value,ensure_ascii=True),flush=True))
        result=pending(incoming,plan,seen)
        if args.workers>1:
            known={item['folder'].name for item in result}
            result.extend(item for item in packed_inbox.pending(incoming,seen)
                          if item['folder'].name not in known)
            order={code:index for index,code in enumerate(plan['holdings'])}
            result.sort(key=lambda item:(0,order[item['code']]) if item['code'] in order else (1,item['code']))
        return result
    with (CONTROL/'worker.lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        try:
            if args.mode=='execute':
                from historical.hikyuu.ingest.daily_handoff_directory import prepare_handoff
                prepare_handoff(RUN_ROOT,args.plan_sha256)
                from historical.hikyuu.ingest.daily_ack_snapshot import SnapshotPublisher
                snapshot=SnapshotPublisher(acknowledgements,args.plan_sha256,plan['trade_day'])
            print(json.dumps(dict(status='DAILY_WORKER_STARTED',mode=args.mode,trade_day=plan['trade_day'],
                                  phase=args.phase,securities=len(plan['securities']),workers=args.workers)),flush=True)
            if args.workers > 1:
                from historical.hikyuu.ingest.daily_parallel_receiver import receive_parallel
                receive_parallel(db_class=type(db),auth=auth,plan=plan,calendar=calendar,
                    incoming=incoming,acknowledgements=acknowledgements,control=CONTROL,
                    minute_lock=BASE/'minute-production-writer.lock',args=args,stopped=lambda:STOP,
                    pending=discover,select_batch=select_batch,run=run,notice=notice,
                    activity=activity,atomic_notice=publish_notice,tick=tick,prepare=prepare_item)
                return
            while not STOP:
                if incoming.exists() and (incoming.is_symlink() or incoming.resolve(strict=True)!=incoming):
                    raise ValueError('Unexpected incoming path')
                queue=select_batch(discover(incoming,plan,seen),plan,args.phase)
                if not queue:
                    time.sleep(args.poll_seconds)
                    continue
                # Remaining-market runs cannot preempt a holding, so consume a
                # bounded batch without rescanning an ever-growing directory.
                for item in queue:
                    if STOP: break
                    started=time.monotonic()
                    http_before=transport.snapshot()
                    delivery_replay=None
                    try:
                        result=run(db,plan,calendar,item['folder'],item['bundle_sha256'],args.mode,
                                   CONTROL,BASE/'minute-production-writer.lock')
                        delivery_replay=bool(result.get('delivery_replay'))
                        status=result.get('status')
                        if args.mode=='execute' and status in ('SYMBOL_VERIFIED','SYMBOL_PARTIAL_REQUIRES_REVIEW','SYMBOL_REQUIRES_REVIEW'):
                            publish_notice(acknowledgements,item['bundle_sha256'],
                                          notice(result,args.plan_sha256,item['bundle_sha256']))
                        print(json.dumps(dict(event='DAILY_SYMBOL_RESULT',code=item['code'],status=status,
                                              bundle_sha256=item['bundle_sha256'],mode=args.mode,
                                              **activity(result)),ensure_ascii=True),flush=True)
                    except Exception as exc:
                        message=str(exc)
                        if auth.get('pwd'):message=message.replace(auth['pwd'],'[REDACTED]')
                        print(json.dumps(dict(event='DAILY_SYMBOL_ERROR',code=item['code'],
                                              bundle_sha256=item['bundle_sha256'],error_type=type(exc).__name__,
                                              error=message[:200],production_writes='UNKNOWN'),ensure_ascii=True),flush=True)
                    seen.add(item['folder'].name)
                    http_after=transport.snapshot()
                    print(json.dumps(dict(event='DAILY_SYMBOL_TIMING',code=item['code'],
                        delivery_replay=delivery_replay,
                        elapsed_seconds=round(time.monotonic()-started,4),
                        http_requests=http_after['requests']-http_before['requests'],
                        http_connections=http_after['connections']-http_before['connections'],
                        http_seconds=round(http_after['seconds']-http_before['seconds'],4))),flush=True)
        finally:
            try:
                if snapshot is not None: snapshot.flush()
            finally:
                transport.close()
                fcntl.flock(lock,fcntl.LOCK_UN)
    print(json.dumps(dict(status='DAILY_WORKER_STOPPED',mode=args.mode)),flush=True)


if __name__=='__main__':main()
