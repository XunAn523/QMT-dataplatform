"""Deliver per-security daily source bundles, holdings first.

The historical Windows runner must be the attested cooperative-lock version.
This command does not start a timer, write databases or delete caches.
"""
import argparse
from collections import Counter
from contextlib import contextmanager, ExitStack
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import posixpath
import re
import socket
import time
from historical.hikyuu.ingest.daily_capture_timing import Timings, TimedAPI, TimedSFTP

from historical.hikyuu.ingest.collect_terminal_sample import verify_connection
from historical.hikyuu.ingest.daily_market_calendar import valid_open
from historical.hikyuu.ingest.daily_market_calendar_bundle import decode as decode_calendar
from historical.hikyuu.ingest.daily_market_backpressure import DeliveryWindow
from historical.hikyuu.ingest.daily_market_capture_queue import capture_and_deliver, SourceDayRollover
from historical.hikyuu.ingest.daily_market_run_plan import load_plan
from historical.hikyuu.ingest.history_worker_attestation import history_guard, require_active_cooperative
from historical.hikyuu.ingest.inspect_terminal_market_universe import read_remote
from historical.hikyuu.ingest.run_terminal_holdings_backfill import deliver, remote_read
from historical.hikyuu.ingest.run_terminal_market_backfill import ensure_dir
from historical.hikyuu.ingest.terminal_symbol_coordination import symbol_lock
from historical.hikyuu.ingest.daily_run_result import capture_exit_code
from historical.hikyuu.ingest.daily_transport_retry import retry_daily_transport as retry_transport

HISTORY_SHA='579ab228f75c337b973cb603afc7c24ddae45b8b642084ae330772920d722330'


def ordered(plan,phase,selected=None):
    if phase not in ('holdings','remaining','all'): raise ValueError('Invalid capture phase')
    holdings=plan['holdings']
    holding_set=set(holdings)
    remaining=[r['symbol'] for r in plan['securities'] if r['symbol'] not in holding_set]
    result=holdings if phase=='holdings' else remaining if phase=='remaining' else holdings+remaining
    if selected is None: return result
    if not selected or len(selected)!=len(set(selected)) or any(code not in result for code in selected):
        raise ValueError('Selected securities must be distinct and belong to the chosen phase')
    chosen=set(selected)
    return [code for code in result if code in chosen]


def main():
    import msvcrt
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--terminal',required=True,type=Path)
    parser.add_argument('--plan-sha256',required=True)
    parser.add_argument('--calendar-sha256',required=True)
    parser.add_argument('--phase',choices=('holdings','remaining','all'),default='all')
    parser.add_argument('--symbol',action='append',help='Limit this run to a security in the chosen phase')
    parser.add_argument('--source-attempt',help='Capture a new source bundle for a scoped recovery lease')
    parser.add_argument('--require-same-day',action='store_true',help='Stop if the market date changes')
    parser.add_argument('--max-inflight',type=int,default=0,help='Maximum unconfirmed deliveries; 0 disables waiting')
    parser.add_argument('--packed-delivery',action='store_true',help='Single-file transport; requires packed-capable receiver')
    parser.add_argument('--upload-workers',type=int,choices=range(1,9),default=1,
                        help='Pipeline uploads on independent connections; remaining phase only')
    args=parser.parse_args()
    if args.source_attempt is not None and (not re.fullmatch(r'[0-9a-f]{32}',args.source_attempt)
                                            or not args.symbol or args.phase!='remaining'):
        raise ValueError('A source attempt requires a scoped remaining-phase capture')
    if not 0<=args.max_inflight<=256: raise ValueError('Invalid maximum unconfirmed deliveries')
    if args.upload_workers>1 and (not args.packed_delivery or args.phase!='remaining' or args.max_inflight<args.upload_workers):
        raise ValueError('Upload pipeline requires remaining phase, packed delivery and a bounded ACK window')
    if os.name!='nt' or socket.gethostname().casefold()!='xuanling07':
        raise ValueError('Run on the approved terminal host')
    if any(not re.fullmatch(r'[0-9a-f]{64}',x) for x in (args.plan_sha256,args.calendar_sha256)):
        raise ValueError('Invalid input digest')
    repo=Path.cwd()
    history=repo/'artifacts/historical/hikyuu/terminal_market_backfill'/HISTORY_SHA
    source=repo/'historical/hikyuu/ingest'
    control=repo/'artifacts/historical/hikyuu/terminal_daily_runs'/args.plan_sha256
    control.mkdir(parents=True,exist_ok=True)
    if (control/'STOP').exists(): raise ValueError('Daily STOP marker is set')
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment,connect_sftp
    config=config_from_environment(os.environ)
    if posixpath.basename(config.remote_root)!='qmt_kline': raise ValueError('Unexpected delivery root')
    ssh=sftp=api=None
    def open_connection():
        nonlocal ssh,sftp
        if sftp is None:
            ssh,sftp=connect_sftp(config)
            sftp.get_channel().settimeout(30)
        return sftp
    def reset_connection():
        nonlocal ssh,sftp
        try:
            if sftp is not None:sftp.close()
        finally:
            if ssh is not None:ssh.close()
            ssh=sftp=None
    with (control/'runner.lock').open('a+b') as lock:
        lock.seek(0,os.SEEK_END)
        if lock.tell()==0:
            lock.write(b'0')
            lock.flush()
        lock.seek(0)
        msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
        stack=ExitStack()
        try:
            history_mode=stack.enter_context(history_guard(history,HISTORY_SHA,source))
            retry_transport(open_connection,reset=reset_connection)
            parent=posixpath.dirname(config.remote_root)
            plan_path=posixpath.join(parent,'hikyuu_market_daily_plans','plan_'+args.plan_sha256+'.json')
            calendar_path=posixpath.join(parent,'hikyuu_market_daily_calendars','calendar_'+args.calendar_sha256+'.json')
            plan=load_plan(read_remote(sftp,plan_path,4*1024*1024),args.plan_sha256)
            now=datetime.now(timezone(timedelta(hours=8)))
            if now.date().isoformat()==plan['trade_day'] and (now.hour,now.minute)<(15,30):
                raise ValueError('Same-day daily capture starts at 15:30 Asia/Shanghai')
            calendar=decode_calendar(read_remote(sftp,calendar_path,65536),args.calendar_sha256,
                                     args.plan_sha256,plan['trade_day'])
            daily_root=posixpath.join(parent,'hikyuu_terminal_daily')
            run_root=posixpath.join(daily_root,'run_'+args.plan_sha256)
            for directory in (daily_root,run_root,posixpath.join(run_root,'hikyuu_terminal_samples')):
                ensure_dir(sftp,directory)
            remote_root=posixpath.join(run_root,'qmt_kline')
            delivery=deliver
            if args.packed_delivery:
                from historical.hikyuu.ingest.daily_packed_delivery import deliver_packed
                delivery=deliver_packed
            from xtquant import xtdata
            api=xtdata
            verify_connection(api,args.terminal.resolve(strict=True))
            counts=Counter()
            symbols=ordered(plan,args.phase,args.symbol)
            stopped=False
            print(json.dumps(dict(status='DAILY_CAPTURE_STARTED',phase=args.phase,securities=len(symbols),
                                  trade_day=plan['trade_day'],history_mode=history_mode,production_writes=False)),flush=True)
            def check_history():
                if args.require_same_day and datetime.now(timezone(timedelta(hours=8))).date().isoformat()!=plan['trade_day']:
                    raise SourceDayRollover('Source day changed while waiting')
                if (control/'STOP').exists(): raise ValueError('Daily STOP marker is set')
                if history_mode == 'ACTIVE_COOPERATIVE':
                    require_active_cooperative(history,HISTORY_SHA,source)
                elif (history/'STOP').exists():
                    raise ValueError('Historical STOP is set')
            @contextmanager
            def shared(code):
                check_history()
                with symbol_lock(history,code,stop_file=control/'STOP'):
                    check_history()
                    yield
            if args.upload_workers>1:
                from historical.hikyuu.ingest.daily_capture_pipeline import run_pipelined
                result=run_pipelined(api=api,plan=plan,calendar=calendar,symbols=symbols,
                    at=lambda:datetime.now(timezone(timedelta(hours=8))),control=control,
                    source_root=(control/'sources'/('retry_'+args.source_attempt)) if args.source_attempt else None,
                    source_attempt=args.source_attempt,
                    shared=shared,check_history=check_history,sftp=sftp,run_root=run_root,
                    remote_root=remote_root,connector=lambda:connect_sftp(config),
                    workers=args.upload_workers,limit=args.max_inflight,
                    require_same_day=args.require_same_day,
                    emit=lambda value:print(json.dumps(value,ensure_ascii=True),flush=True))
                print(json.dumps(result),flush=True)
                return capture_exit_code(result, len(symbols), True)
            window=None
            if args.max_inflight:
                results_root=posixpath.join(run_root,'hikyuu_terminal_daily_results')
                window=DeliveryWindow(args.plan_sha256,plan['trade_day'],args.max_inflight,
                    lambda digest:retry_transport(
                        lambda:remote_read(open_connection(),posixpath.join(results_root,digest+'.json')),
                        reset=reset_connection,check=check_history),
                    check_history,lambda value:print(json.dumps(value,ensure_ascii=True),flush=True),
                    exclude_blocked_polls=True)
            for index,code in enumerate(symbols,1):
                timing=Timings()
                item_start=time.perf_counter()
                replay=None
                if (control/'STOP').exists():
                    print(json.dumps(dict(status='DAILY_CAPTURE_STOPPED',completed=index-1)),flush=True)
                    stopped=True
                    break
                if args.require_same_day and datetime.now(timezone(timedelta(hours=8))).date().isoformat()!=plan['trade_day']:
                    print(json.dumps(dict(status='DAILY_SOURCE_DAY_ROLLOVER',completed=index-1)),flush=True)
                    stopped=True
                    break
                with timing.measure('history_check'):
                    check_history()
                with timing.measure('ack_wait'):
                    if window is not None and len(window.pending)>=window.limit: window.wait()
                if not valid_open(calendar,code[-2:],plan['trade_day']):
                    counts['TRADING_DAY_UNCONFIRMED']+=1
                else:
                    try:
                        def capture_one():
                            timed_sftp=TimedSFTP(open_connection(),timing)
                            return capture_and_deliver(TimedAPI(api,timing),code,plan['trade_day'],lambda:datetime.now(timezone(timedelta(hours=8))),
                                                   (control/'sources'/('retry_'+args.source_attempt)) if args.source_attempt else control/'sources',lock_factory=shared,
                                                   source_attempt=args.source_attempt,
                                                   deliver=lambda files:delivery(timed_sftp,remote_root,files),
                                                   require_same_day=args.require_same_day,timings=timing,
                                                   recheck_delivered=True)
                        with timing.measure('capture_delivery_total'):
                            result=retry_transport(capture_one,reset=reset_connection,check=check_history,
                                emit=lambda value:print(json.dumps(value),flush=True))
                        replay=result.get('replay',False)
                        counts[result['status']]+=1
                        if window is not None: window.add(code,result['bundle_sha256'])
                        if code in plan['holdings'] or args.symbol:
                            print(json.dumps(dict(status=result['status'],code=code,
                                                  bundle_sha256=result['bundle_sha256'],index=index)),flush=True)
                    except SourceDayRollover:
                        print(json.dumps(dict(status='DAILY_SOURCE_DAY_ROLLOVER',completed=index-1,code=code)),flush=True)
                        stopped=True
                        break
                    except Exception as exc:
                        counts['CAPTURE_REQUIRES_REVIEW']+=1
                        print(json.dumps(dict(status='CAPTURE_REQUIRES_REVIEW',code=code,
                                              error_type=type(exc).__name__)),flush=True)
                if replay is not True or index%100==0:
                    print(json.dumps(dict(status='DAILY_CAPTURE_TIMING',code=code,index=index,
                        replay=replay,elapsed_seconds=round(time.perf_counter()-item_start,6),
                        stages=timing.snapshot(),pending=len(window.pending) if window else None)),flush=True)
                if index%25==0 or index==len(symbols):
                    print(json.dumps(dict(status='DAILY_CAPTURE_PROGRESS',completed=index,total=len(symbols),
                                          counts=dict(counts))),flush=True)
            if window is not None and not (control/'STOP').exists(): window.wait(drain=True)
            result=dict(status='DAILY_CAPTURE_STOPPED' if stopped else 'DAILY_CAPTURE_FINISHED_NOT_PUBLICATION_CONFIRMATION',
                                  counts=dict(counts),ack_counts=dict(window.counts) if window else None,
                                  ack_pending=len(window.pending) if window else None,
                                  production_writes=False,cache_deleted=False)
            print(json.dumps(result),flush=True)
            return capture_exit_code(result,len(symbols),window is not None)
        finally:
            try:
                if sftp is not None:sftp.close()
                if ssh is not None:ssh.close()
                if api is not None:api.disconnect()
            finally:
                stack.close()
                lock.seek(0)
                msvcrt.locking(lock.fileno(),msvcrt.LK_UNLCK,1)


if __name__=='__main__':raise SystemExit(main())
