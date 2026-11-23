"""Immediate, isolated real-archive pressure test; never operates production units.

Archive reads are verified and bounded. Tests use real raw bytes and actual
deployed fitting/bar/gateway code, but no SDK connection or production sockets.
This is a peak-window rate test, NOT a five-times-full-day volume assertion.
"""
from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import replace
from datetime import datetime, timedelta
import hashlib
import json
import math
import multiprocessing as mp
import os
from pathlib import Path
import socket
import sys
import threading
import time
from zoneinfo import ZoneInfo
from scripts.verify.pressure_safety import PressureGuard, admission

PATHS = ('/ws/quote','/ws/poller/l2/quote','/ws/poller/l2/order','/ws/poller/l2/transaction',
         '/ws/raw','/ws/l2-book','/ws/bars')


def write(path, value):
    data=json.dumps(value,sort_keys=True).encode()
    temp=path.with_suffix('.tmp');temp.write_bytes(data);temp.replace(path)


def digest(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        while chunk:=f.read(1024*1024):h.update(chunk)
    return h.hexdigest()


def bounded_path(root, relative):
    path=(root/relative).resolve()
    if not path.is_relative_to(root.resolve()):raise ValueError('archive path escapes root')
    return path


def prepare(root, out, day, window_seconds):
    admission(root)
    import pyarrow.parquet as pq
    from realtime.streaming.raw_journal import _decode_record
    index_data=(root/'archive-index.json').read_bytes()
    entries=json.loads(index_data)['entries']
    start=datetime.fromisoformat(day).replace(tzinfo=ZoneInfo('Asia/Shanghai'))
    lo,hi=int(start.timestamp()*1e9),int((start+timedelta(days=1)).timestamp()*1e9)
    seconds,tenths=Counter(),Counter(); candidates=[]; gaps=0; total=0
    for entry in entries:
        path=bounded_path(root,entry['parquet_relative_path'])
        p=pq.ParquetFile(path)
        if all((s:=p.metadata.row_group(i).column(5).statistics) is not None and s.has_min_max
               and (s.max<lo or s.min>=hi) for i in range(p.metadata.num_row_groups)):continue
        present=False
        for batch in p.iter_batches(batch_size=50000,columns=['published_at_utc_ns','event_type']):
            pairs=list(zip(batch.column(0).to_pylist(),batch.column(1).to_pylist()))
            gaps+=sum(lo<=t<hi and kind=='raw.gap' for t,kind in pairs)
            ts=[t for t,kind in pairs if lo<=t<hi and kind=='raw.frame']
            if len(ts):
                present=True;total+=len(ts)
                for divisor,target in ((10**9,seconds),(10**8,tenths)):
                    target.update(t//divisor for t in ts)
        if present:candidates.append(entry)
    if not seconds:raise ValueError('no real archived frames for requested day')
    peak=max(seconds,key=seconds.get);begin=(peak-window_seconds//2)*10**9;end=begin+window_seconds*10**9
    records=[]; used=[]
    for entry in candidates:
        path=bounded_path(root,entry['parquet_relative_path']);p=pq.ParquetFile(path)
        if all((s:=p.metadata.row_group(i).column(5).statistics) is not None and s.has_min_max
               and (s.max<begin or s.min>=end) for i in range(p.metadata.num_row_groups)):continue
        if digest(path)!=entry['parquet_sha256']:raise ValueError('archive checksum mismatch')
        used.append(dict(path=entry['parquet_relative_path'],sha256=entry['parquet_sha256']))
        for batch in p.iter_batches(batch_size=2000,columns=['published_at_utc_ns','wal_record_json']):
            for row in batch.to_pylist():
                if begin<=row['published_at_utc_ns']<end:
                    stored=_decode_record(row['wal_record_json'])
                    if stored.event_type=='raw.frame':records.append((stored.journal_sequence,row['wal_record_json']))
    records.sort(key=lambda r:r[0])
    if not records:raise ValueError('peak window sample unavailable')
    path=out/'sample.jsonl'
    with path.open('xb') as f:
        for _,line in records:f.write(line+b'\n')
    feeds=Counter();symbols=set()
    from realtime.benchmarks.callback_sample import audit_callback_sample
    callback_audit=audit_callback_sample(json.loads(line)['payload'] for _,line in records)
    for _,line in records:
        p=json.loads(line)['payload'];feeds[p['feed_kind']]+=1;symbols.add(p['symbol'])
    manifest=dict(day=day,archive_index_sha256=hashlib.sha256(index_data).hexdigest(),files=used,
                  archived_day_frames=total,archived_day_gaps=gaps,peak_1s=seconds[peak],
                  peak_100ms=max(tenths.values()),window_start_ns=begin,window_end_ns=end,
                  sample_frames=len(records),sample_sha256=digest(path),feeds=dict(feeds),symbols=sorted(symbols),
                  callback_audit=callback_audit,
                  full_day_coverage_proven=False,scope='sealed archived real peak-window; not full-day volume')
    write(out/'manifest.json',manifest)
    return manifest


def free_port():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]


def resources():
    try:
        rss=int(Path('/proc/self/statm').read_text().split()[1])*os.sysconf('SC_PAGE_SIZE')
        return dict(rss_bytes=rss,fd_count=len(list(Path('/proc/self/fd').iterdir())))
    except OSError:return {}


def summary(hist):
    count=sum(hist.values());result={'samples':count}
    if not count:return result
    for label,q in [('p99_ns',.99),('p999_ns',.999),('max_ns',1.)]:
        seen=0
        for bucket,n in sorted(hist.items()):
            seen+=n
            if seen>=math.ceil(count*q):result[label]=bucket*1000;break
    return result


def latency_bucket_us(value_ns):
    """At most 2048 finite buckets plus logarithmic tails; no per-event keys.

    Keep 1-us resolution through 1024 us, then 128 buckets per power of two.
    Percentiles are upper bounds; maxima are tracked separately without rounding.
    """
    us=(value_ns+999)//1000
    if us<=1024:return us
    step=1 << (us.bit_length()-8)
    return ((us+step-1)//step)*step


def worker(kind, endpoint, outputs, port, route, release, state_path, stop, high_watermark):
    sys.path.insert(0,release)
    from realtime.runtime.live_stages import L2LiveWorker, BarLiveWorker, GatewayLiveWorker
    from realtime.runtime.zmq_live_bus import ZmqLivePublisher, ZmqLiveSubscriber
    from realtime.runtime.hot_path_gc import HotPathGcGuard
    from realtime.streaming import RealtimeService, FeedKind, SourceCatalog, SourceCapability
    from realtime.streaming.l2_fit import L2Fitter
    from realtime.streaming.bars import BarBuilder
    catalog=SourceCatalog((SourceCapability(source_id='qmt',enabled=True,feeds=frozenset(FeedKind),
                                           max_depth=10,bar_input_feed=FeedKind.L2_TRANSACTION),))
    hist=Counter();wait_hist=Counter();problem=[];stage=[None];maxima=[0,0]
    def latency(v):
        internal=v['total_ns'];callback=v['raw_queue_wait_ns']+internal
        hist[latency_bucket_us(internal)]+=1
        wait_hist[latency_bucket_us(callback)]+=1
        maxima[0]=max(maxima[0],internal);maxima[1]=max(maxima[1],callback)
    def report():
        value=dict(pid=os.getpid(),kind=kind,route=route,release=release,errors=problem,**resources())
        if stage[0] is not None:value.update(metrics=stage[0].snapshot())
        if hist:
            internal=summary(hist.copy());callback=summary(wait_hist.copy())
            internal['max_ns']=maxima[0];callback['max_ns']=maxima[1]
            value.update(internal_fit=internal,callback_to_fit=callback)
        write(Path(state_path),value)
    reporting_stop=threading.Event()
    def telemetry():
        try:
            while not reporting_stop.wait(1):report()
        except Exception as exc:
            problem.append('telemetry: '+type(exc).__name__);stop.set()
    def pump():
        reporter=threading.Thread(target=telemetry,daemon=True);reporter.start()
        try:
            with HotPathGcGuard():
                while not stop.is_set():
                    stage[0].pump(max_messages=256,timeout_ms=20)
        except BaseException as exc:problem.append(type(exc).__name__+': '+str(exc)[:200]);stop.set()
        finally:
            reporting_stop.set();reporter.join(timeout=5);report()
    if kind in ('l2','bars'):
        with ZmqLiveSubscriber((endpoint,),topics=('raw.qmt.',),high_watermark=high_watermark) as sub, ZmqLivePublisher(outputs[0],high_watermark=high_watermark) as pub:
            stage[0]=(L2LiveWorker(subscriber=sub,publisher=pub,fitter=L2Fitter(max_depth=10,checkpoint_writes_enabled=False),latency_observer=latency)
                      if kind=='l2' else BarLiveWorker(subscriber=sub,publisher=pub,builder=BarBuilder(checkpoint_writes_enabled=False),catalog=catalog))
            pump()
    else:
        import uvicorn
        from realtime.ws_gateway.app import create_app
        from realtime.ws_gateway.security import PublicWsSecurityPolicy,TrustedIntranetIdentityProvider
        if route in PATHS[:4]:
            from realtime.legacy_compat.app import create_legacy_candidate_app
            from realtime.legacy_compat.native_hub import NativePollerHub,original_route_feeds
            os.environ['DATA_PLATFORM_ORIGINAL_WS_ROUTE']=route
            hub=NativePollerHub(enabled_feeds=original_route_feeds(route))
            service=RealtimeService(catalog=catalog,hub=hub,checkpoint_writes_enabled=False)
            app=create_legacy_candidate_app(service,native_only=True)
            endpoints=(endpoint,);topics=tuple('raw.qmt.s0.'+f for f in original_route_feeds(route))
        else:
            service=RealtimeService(catalog=catalog,checkpoint_writes_enabled=False)
            policy=PublicWsSecurityPolicy(tls_terminated=True,identity_provider=TrustedIntranetIdentityProvider(),
                allow_raw=True,max_connections=0,max_symbols=10000,max_message_bytes=2097152)
            app=create_app(service,stream_route=route,security_policy=policy)
            endpoints=(endpoint,) if route=='/ws/raw' else tuple(outputs)
            topics=({'/ws/raw':'raw.qmt.','/ws/l2-book':'public.l2','/ws/bars':'public.bars'}[route],)
        with ZmqLiveSubscriber(endpoints,topics=topics,high_watermark=high_watermark) as sub:
            stage[0]=GatewayLiveWorker(subscriber=sub,hub=service.hub)
            thread=threading.Thread(target=pump,daemon=True);thread.start()
            server=uvicorn.Server(uvicorn.Config(app,host='127.0.0.1',port=port,log_level='error',access_log=False))
            threading.Thread(target=lambda:(stop.wait(),setattr(server,'should_exit',True)),daemon=True).start()
            server.run();thread.join(timeout=3)


def reader(port,route,symbols,release,state_path,stop):
    sys.path.insert(0,release)
    from websockets.sync.client import connect
    from realtime.consumer import decode_raw_binary_frame
    counts=Counter();h=hashlib.sha256();problem=[];raw_count=0
    value=dict(ready=False,route=route,pid=os.getpid())
    reporting_stop=threading.Event()
    def report():
        write(Path(state_path),dict(value.copy(),counts=counts.copy(),raw_count=raw_count,raw_hash=h.hexdigest(),errors=problem[-20:],**resources()))
    def telemetry():
        try:
            while not reporting_stop.wait(1):report()
        except Exception as exc:
            problem.append('telemetry: '+type(exc).__name__);stop.set()
    reporter=threading.Thread(target=telemetry,daemon=True);reporter.start()
    try:
        path=route+('?symbols='+','.join(symbols) if route in PATHS[:4] else '')
        for attempt in range(120):
            try:ws=connect(f'ws://127.0.0.1:{port}{path}',proxy=None,open_timeout=.5,close_timeout=.2,max_size=2097152);break
            except (OSError,TimeoutError):time.sleep(.1)
        else:raise RuntimeError('gateway never ready')
        with ws:
            if route not in PATHS[:4]:
                request=dict(op='subscribe',source_id='qmt',symbols=symbols,stream=route.rsplit('/',1)[1])
                if route=='/ws/raw':request.update(feeds=['l1_tick','l2_quote','l2_order','l2_transaction'],encoding='binary')
                elif route=='/ws/l2-book':request['depth']=10
                else:request['periods']=['1m','5m','15m','30m','60m']
                ws.send(json.dumps(request))
            first=json.loads(ws.recv(timeout=5));value['initial_type']=first.get('type',first.get('event_type'))
            value['ready']=True
            while not stop.is_set():
                try:wire=ws.recv(timeout=.25)
                except TimeoutError:continue
                frame=dict(decode_raw_binary_frame(wire).envelope) if isinstance(wire,bytes) else json.loads(wire)
                event=frame.get('event_type',frame.get('type','unknown'));counts[event]+=1
                if event=='raw.frame':
                    raw_count+=1;h.update(frame['payload']['payload_hash_sha256'].encode())
                if event in {'raw.gap','control.resync_required','transport_degraded','control.rejected'}:
                    problem.append(event+': '+str(frame.get('payload',{}).get('reason',frame.get('reason',''))))
    except BaseException as exc:problem.append(type(exc).__name__+': '+str(exc)[:200])
    finally:
        reporting_stop.set();reporter.join(timeout=5);report()


def run(args, manifest):
    admission(args.archive_root)
    from realtime.streaming.raw_journal import _decode_record
    from realtime.runtime.qmt_pipeline import qmt_stored_fact_to_raw
    from realtime.runtime.live_stages import QmtSourceLivePublisher
    from realtime.runtime.zmq_live_bus import ZmqLivePublisher
    from realtime.benchmarks.callback_sample import audit_callback_sample
    # Recompute from checksum-validated records; never trust an editable manifest
    # to waive a missing native batch boundary.
    audit=audit_callback_sample(_decode_record(line).payload for line in (args.out/'sample.jsonl').read_bytes().splitlines())
    write(args.out/'callback-audit.json',audit)
    if not audit['passed']:
        raise ValueError('real complete callback sample unavailable; see callback-audit.json')
    facts=[qmt_stored_fact_to_raw(_decode_record(line)) for line in (args.out/'sample.jsonl').read_bytes().splitlines()]
    ctx=mp.get_context('spawn');stop=ctx.Event();reader_stop=ctx.Event();children=[];readers=[];states=[];results=[]
    endpoint=f'tcp://127.0.0.1:{free_port()}'
    l2=[f'tcp://127.0.0.1:{free_port()}' for _ in range(2)];bars=[f'tcp://127.0.0.1:{free_port()}' for _ in range(2)]
    stages=args.multipliers;baseline=max(manifest['peak_1s'],manifest['peak_100ms']*10)
    raw_hash=hashlib.sha256();feed_sequences=Counter();total=0
    def start(kind,outputs,port,route,release,name):
        state=args.out/(name+'.json');states.append(state)
        child=ctx.Process(target=worker,args=(kind,endpoint,outputs,port,route,release,str(state),stop,args.high_watermark));child.start();children.append(child)
    try:
        with ZmqLivePublisher(endpoint,high_watermark=args.high_watermark) as pub:
            source=QmtSourceLivePublisher(pub)
            for i in range(2):
                start('l2',[l2[i]],0,None,args.worker_release,f'l2-{i}')
                start('bars',[bars[i]],0,None,args.worker_release,f'bars-{i}')
            for index,route in enumerate(PATHS):
                for replica in range(2):
                    port=free_port();release=args.original_release if index<4 else args.stream_release
                    start('gateway',l2 if route=='/ws/l2-book' else bars,port,route,release,f'gateway-{index}-{replica}')
                    state=args.out/f'reader-{index}-{replica}.json'
                    child=ctx.Process(target=reader,args=(port,route,manifest['symbols'],release,str(state),reader_stop))
                    child.start();readers.append((child,state))
            for _ in range(240):
                if all(p.exists() and (v:=json.loads(p.read_text())).get('ready') and v.get('pid')==child.pid for child,p in readers):break
                if stop.is_set():raise RuntimeError('worker failed during startup')
                time.sleep(.1)
            else:raise RuntimeError('consumers did not become ready')
            time.sleep(.5)
            for stage_index,multiplier in enumerate(stages):
                rate=baseline*multiplier;count=max(len(facts),int(rate*args.seconds));started=time.perf_counter();worst_lag=0.;begin_total=total
                for i in range(count):
                    if stop.is_set() or time.perf_counter()-started>=args.seconds:break
                    due=started+i/rate;delay=due-time.perf_counter()
                    if delay>0:time.sleep(delay)
                    worst_lag=max(worst_lag,time.perf_counter()-due)
                    old=facts[i%len(facts)];cycle=stage_index*100000+i//len(facts);total+=1;feed_sequences[old.feed_kind]+=1
                    raw=replace(old,source_session_id=f'pressure-{cycle}',source_generation=cycle+1,
                        source_sequence=total,feed_sequence=feed_sequences[old.feed_kind],
                        l2_update=None,l2_book_event=None,trade=None,
                        metadata={**old.metadata,'received_at_mono_ns':time.perf_counter_ns()})
                    raw_hash.update(hashlib.sha256(raw.raw_payload).hexdigest().encode())
                    if not source.publish(raw):raise RuntimeError('test source would block')
                duration=time.perf_counter()-started;sent=total-begin_total
                stage=dict(multiplier=multiplier,target_rate=rate,actual_rate=sent/duration,sent=sent,seconds=duration,max_schedule_lag_seconds=worst_lag,
                           worker_states=[json.loads(p.read_text()) for p in states if p.exists()])
                results.append(stage);write(args.out/'progress.json',dict(stages=results,total_sent=total))
                print(json.dumps({k:v for k,v in stage.items() if k!='worker_states'}),flush=True)
                time.sleep(3)
                if stop.is_set():break
            time.sleep(5)
            transport=pub.snapshot()
        reader_stop.set()
        for child,_ in readers:child.join(timeout=3)
        stop.set()
        for child in children:child.join(timeout=4)
        worker_states=[json.loads(p.read_text()) for p in states if p.exists()]
        reader_states=[json.loads(p.read_text()) for _,p in readers if p.exists()]
        raw_readers=[r for r in reader_states if r['route']=='/ws/raw']
        checks=dict(all_children_reported=len(worker_states)==18 and len(reader_states)==14,
            all_four_real_feeds=set(manifest['feeds'])=={'l1_tick','l2_quote','l2_order','l2_transaction'},
            all_routes_received_business=all(any(n>0 and k in {'quote_snapshot','l2_snapshot','l2_order_batch','l2_transaction_batch','raw.frame','l2.book','bar.update','bar.final'} for k,n in r.get('counts',{}).items()) for r in reader_states),
            five_times_rate_reached=any(r['multiplier']==5 and r['actual_rate']>=r['target_rate']*.99 and r['max_schedule_lag_seconds']<=.1 for r in results),
            raw_lossless=len(raw_readers)==2 and all(r.get('raw_count')==total and r.get('raw_hash')==raw_hash.hexdigest() for r in raw_readers),
            no_worker_errors=all(not r.get('errors') for r in worker_states),
            no_consumer_errors=all(not r.get('errors') for r in reader_states),
            no_transport_gaps=all(r.get('metrics',{}).get('input_gap_total',0)==0 for r in worker_states),
            no_output_block=transport.would_block_total==0 and all(r.get('metrics',{}).get('output_would_block_total',0)==0 for r in worker_states),
            fit_p99_bounded=all(r.get('internal_fit',{}).get('p99_ns',10**12)<=1000000 for r in worker_states if r['kind']=='l2'),
            no_child_crash=all(c.exitcode==0 for c in children) and all(c.exitcode==0 for c,_ in readers))
        result=dict(passed=all(checks.values()),checks=checks,manifest=manifest,stages=results,
                    worker_states=worker_states,consumer_states=reader_states,total_sent=total,
                    scope='real peak-window replay through deployed hot L2/bar and 14 WS processes; no SDK, nginx or cold persistence load; NOT full-day 5x volume',
                    component_releases=dict(worker=args.worker_release,original=args.original_release,stream=args.stream_release))
        result['test_config']=dict(high_watermark=args.high_watermark,subscription_capacity=1024,max_bytes_per_second=10485760,
                                   stage_wall_seconds=args.seconds,asynchronous_telemetry=True)
        write(args.out/'result.json',result);(args.out/'result.json.sha256').write_text(digest(args.out/'result.json')+'  result.json\n')
        print(json.dumps(dict(passed=result['passed'],checks=checks,result=str(args.out/'result.json'))),flush=True)
        return result['passed']
    finally:
        stop.set();reader_stop.set()
        for child in children+[c for c,_ in readers]:
            if child.is_alive():child.terminate()
            child.join(timeout=3)


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--archive-root',type=Path,required=True)
    parser.add_argument('--out',type=Path,required=True);parser.add_argument('--day',required=True)
    parser.add_argument('--worker-release',required=True);parser.add_argument('--original-release',required=True);parser.add_argument('--stream-release',required=True)
    parser.add_argument('--seconds',type=int,default=30);parser.add_argument('--window-seconds',type=int,default=60)
    parser.add_argument('--high-watermark',type=int,default=65536)
    parser.add_argument('--multipliers',type=int,nargs='+',default=[1,2,5]);parser.add_argument('--prepare-only',action='store_true')
    args=parser.parse_args()
    if not 1024<=args.high_watermark<=65536:raise ValueError('bounded high watermark required')
    if not 1<=args.seconds<=600 or not 10<=args.window_seconds<=300 or not set(args.multipliers)<={1,2,5}:raise ValueError('bounded stress parameters required')
    if args.out.resolve().is_relative_to(args.archive_root.resolve()):raise ValueError('output cannot touch archive')
    if os.name!='nt' and not args.out.resolve().is_relative_to(Path('/var/lib/data-platform/realtime/pressure-acceptance')):
        raise ValueError('Linux evidence must stay in dedicated pressure-acceptance directory')
    # Before mkdir, manifest/sample reads, pyarrow imports, or child creation.
    # Covers --prepare-only and existing samples equally; no CLI bypass.
    with PressureGuard(args.archive_root):
        execute(args)


def execute(args):
    args.out.mkdir(parents=True,exist_ok=True)
    if any(args.out.glob('reader-*.json')):raise ValueError('use a fresh output directory for every run')
    manifest_path=args.out/'manifest.json'
    manifest=json.loads(manifest_path.read_text()) if manifest_path.exists() else prepare(args.archive_root,args.out,args.day,args.window_seconds)
    if manifest['day']!=args.day or digest(args.out/'sample.jsonl')!=manifest['sample_sha256']:raise ValueError('sample binding mismatch')
    print(json.dumps(manifest),flush=True)
    if not args.prepare_only:
        try:passed=run(args,manifest)
        except Exception as exc:
            write(args.out/'failure.json',dict(passed=False,error_type=type(exc).__name__,reason=str(exc)[:300]))
            raise
        raise SystemExit(0 if passed else 2)


if __name__=='__main__':main()
