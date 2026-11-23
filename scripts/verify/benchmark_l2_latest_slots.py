"""Bounded offline microbenchmarks: no SDK, production endpoint or market replay.

Input compares the previous explicit two-decode/context-copy chain to the shared
projection. IPC compares decoder catch-up after a paused reader, not OS transport
latency. Shared-slot write cost is reported separately, never hidden in a gain.
"""
from pathlib import Path
from dataclasses import replace
from statistics import median
from types import SimpleNamespace
import argparse,gc,json,math,platform,subprocess,sys,tempfile,time
from realtime.streaming.contracts import RawInput,FeedKind
from realtime.providers.qmt import normalize_qmt_raw
from realtime.split_runtime.l2_input import decode_document
from realtime.split_runtime.l2_source_clock import raw_source_time_ns
from realtime.split_runtime.protocol import timestamp
from realtime.split_runtime.latest_book_slots import SlotWriter,SlotReader
from realtime.split_runtime.book_ipc import prepare_wire,decode_book,FORMAT_V2,BookReplayCache
from realtime.split_runtime.infra import encode
from realtime.runtime.zmq_live_bus import LiveMessage

SYMBOLS=('600900.SH','603601.SH','688126.SH','688449.SH','688981.SH','600519.SH','600938.SH',
 '600941.SH','601088.SH','300342.SZ','000333.SZ','000538.SZ','000651.SZ','000858.SZ','002032.SZ')

def stats(samples):
    values=sorted(samples);n=len(values)
    return dict(count=n,p50_ns=values[math.ceil(n*.5)-1],p95_ns=values[math.ceil(n*.95)-1],
        p99_ns=values[math.ceil(n*.99)-1],max_ns=values[-1],ge_1ms=sum(v>=1000000 for v in values))

def fixture():
    at=timestamp('2026-11-23',10)
    body=dict(operation='snapshot',event_time_ns=at,bids=[dict(price=10-i*.01,quantity=100+i) for i in range(10)],
        asks=[dict(price=10.01+i*.01,quantity=200+i) for i in range(10)])
    return RawInput(source_id='qmt',source_session_id='offline-fixture',source_generation=1,source_sequence=1,
        feed_sequence=1,feed_kind=FeedKind.L2_QUOTE,symbol=SYMBOLS[0],exchange='SSE',received_at_utc_ns=at,
        payload_encoding='qmt-json-lossless',raw_payload=encode(body),source_sdk_release='offline',
        source_field_schema_revision='qmt-callback-envelope-v1',metadata={'received_at_mono_ns':1,'subscription_config_hash':'a'*64})

def input_pair(raw):
    def before():
        value=replace(raw,metadata={**raw.metadata,'_split_input_received_mono_ns':1})
        source=raw_source_time_ns(value);document=decode_document(value)
        normalized,gap=normalize_qmt_raw(value,_document=document)
        return source,normalized,gap
    def after():
        document=decode_document(raw);source=raw_source_time_ns(raw,_document=document)
        normalized,gap=normalize_qmt_raw(raw,_document=document)
        return source,normalized,gap
    a,b=before(),after()
    assert a[0]==b[0] and a[1].l2_book_event==b[1].l2_book_event and a[2]==b[2] is None
    return before,after

def measure(fn,n):
    samples=[];cpu=time.thread_time_ns();start=time.perf_counter_ns()
    for _ in range(n):
        at=time.perf_counter_ns();fn();samples.append(time.perf_counter_ns()-at)
    return dict(stats(samples),elapsed_ns=time.perf_counter_ns()-start,thread_cpu_ns=time.thread_time_ns()-cpu)

def input_benchmark(raw,n,rounds):
    before,after=input_pair(raw)
    for _ in range(100):before();after()
    results=[]
    for r in range(rounds):
        row={'round':r};order=(('before',before),('after',after)) if r%2==0 else (('after',after),('before',before))
        for name,fn in order:row[name]=measure(fn,n)
        results.append(row)
    a=median(r['before']['p50_ns'] for r in results);b=median(r['after']['p50_ns'] for r in results)
    return dict(scope='input_projection_only; reconstructed_old_chain; no_fit_or_transport',rounds=results,
        median_round_p50_before_ns=a,median_round_p50_after_ns=b,p50_reduction_percent=100*(a-b)/a,
        json_decodes_per_valid_untyped_event=dict(before=2,after=1),
        receive_context_raw_and_metadata_clones=dict(before=1,after=0),equivalent_normalized_event=True)

def backlog_benchmark(raw,rounds):
    from realtime.split_runtime.l2 import L2Lane
    generated=[]
    lane=L2Lane(day='2026-11-23',symbols=(raw.symbol,),admission=SimpleNamespace(accept=lambda **_:True),
        emit=lambda _,value:generated.append(value) or True,incident=lambda *_:None,publish_raw_latest=False)
    lane.ingest(raw,raw.received_at_utc_ns);assert generated
    epoch=generated[0]['book_epoch'];boot='b'*32;frames=[]
    for n in range(1,101):
        for s in SYMBOLS:
            payload=dict(generated[0],symbol=s,book_sequence=n)
            wire=prepare_wire(dict(kind='data',stream='l2_book',payload=payload),encode(payload),format=FORMAT_V2)
            frames.append((s,n,wire))
    def decode(s,n,h,b):
        msg=LiveMessage(topic='split.l2',sequence=n,payload={},producer_replica_id='split-l2',
            producer_boot_epoch=boot,binary_header=h,binary_payload=b)
        value=decode_book(msg,cache=cache)
        assert value.payload['payload']['symbol']==s
        return value.payload['payload']['book_sequence']
    rows=[]
    for r in range(rounds):
        cache=BookReplayCache();a=time.perf_counter_ns();cpu=time.thread_time_ns();last={}
        for s,n,w in frames:last[s]=decode(s,n,w.header,w.body)
        baseline=dict(decoded=len(frames),elapsed_ns=time.perf_counter_ns()-a,thread_cpu_ns=time.thread_time_ns()-cpu)
        with tempfile.TemporaryDirectory(prefix='book-slot-bench-') as root:
            w=SlotWriter(symbols=SYMBOLS,book_epoch=epoch,producer_boot_epoch=boot,test_root=root,enable_notifications=False)
            reader=SlotReader(w.descriptor,symbols=SYMBOLS,producer_boot_epoch=boot,test_root=root)
            try:
                writes=[]
                for s,n,wire in frames:
                    at=time.perf_counter_ns();assert w.offer(s,n,wire.header,wire.body);writes.append(time.perf_counter_ns()-at)
                cache=BookReplayCache();a=time.perf_counter_ns();cpu=time.thread_time_ns();latest={}
                for s,n,h,b,*_ in reader.iter_read():latest[s]=decode(s,n,h,b)
                candidate=dict(decoded=len(latest),elapsed_ns=time.perf_counter_ns()-a,thread_cpu_ns=time.thread_time_ns()-cpu)
                assert latest==last==dict.fromkeys(SYMBOLS,100)
                rows.append(dict(round=r,before=baseline,after=candidate,slot_offer=stats(writes),
                    slot_metrics=w.metrics(),latest_versions_equal=True))
            finally:reader.close();w.close()
    a=median(r['before']['elapsed_ns'] for r in rows);b=median(r['after']['elapsed_ns'] for r in rows)
    return dict(scope='paused_decoder_catchup; excludes_OS_transport_and_notification; same_1500_prepared_books',
        rounds=rows,decoded_before=1500,decoded_after=15,decode_reduction_percent=99,
        median_catchup_before_ns=a,median_catchup_after_ns=b,catchup_reduction_percent=100*(a-b)/a,
        queued_payload_bytes_before=sum(len(w) for _,_,w in frames),
        latest_payload_bytes=sum(len(w) for _,_,w in frames[-15:]),slot_mapping_bytes=rows[0]['slot_metrics']['mapping_bytes'],
        notifications_measured=False,producer_old_transport_cost_measured=False)

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--execute',action='store_true');p.add_argument('--output',type=Path)
    p.add_argument('--samples',type=int,default=2000);p.add_argument('--rounds',type=int,default=5);args=p.parse_args()
    if not 100<=args.samples<=10000 or not 3<=args.rounds<=5:raise ValueError('bounded samples/rounds')
    if not args.execute:print(json.dumps(dict(mode='DRY_RUN_NO_NETWORK',samples=args.samples,rounds=args.rounds)));return
    if args.output is None or args.output.exists():raise ValueError('new output required')
    raw=fixture();value=dict(schema='l2-offline-input-slot-benchmark.v1',platform=platform.platform(),python=sys.version,
        gc_enabled=gc.isenabled(),fixture_sha256=__import__('hashlib').sha256(raw.raw_payload).hexdigest(),
        input=input_benchmark(raw,args.samples,args.rounds),backlog=backlog_benchmark(raw,args.rounds),
        SDK_started=False,network_used=False,market_latency_pass=False,production_feature_enabled=False)
    with args.output.open('x',encoding='utf8') as f:json.dump(value,f,indent=2)
    print(json.dumps(dict(input_p50_reduction_percent=value['input']['p50_reduction_percent'],
        catchup_reduction_percent=value['backlog']['catchup_reduction_percent'],decoded_before=1500,decoded_after=15,
        platform=value['platform'],market_latency_pass=False)))
if __name__=='__main__':main()
