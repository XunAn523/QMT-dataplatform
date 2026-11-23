"""Offline synthetic equivalence/performance and ten-cycle memory experiment.

No SDK, production sockets, replay or production writes. Timing includes caller
diagnostics and test digest; this is not a market latency acceptance result.
"""
import argparse
from dataclasses import replace
from datetime import date, timedelta
import gc
from hashlib import sha256
import json
from pathlib import Path
import statistics
import sys
import time
from types import SimpleNamespace


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--checkout',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--memory',action='store_true')
    args=parser.parse_args()
    if args.output.exists():raise ValueError('new evidence file required')
    sys.path.insert(0,str(args.checkout.resolve()))
    from realtime.split_runtime.l2 import L2Lane
    from realtime.split_runtime.protocol import timestamp
    from realtime.streaming.contracts import FeedKind,L2BookEvent,PriceLevel
    from realtime.tests.streaming.test_l2_book import _raw
    from realtime.tests.runtime.test_l2_quantity_contract import document
    from realtime.split_runtime.l2_book_policy import L2BookPolicy

    symbols=tuple(f'{600900+n:06d}.SH' for n in range(15))
    doc=document();doc['symbols']=list(symbols)
    policy=L2BookPolicy.from_document(doc,symbols)
    base=timestamp('2026-11-16',13)
    facts=[];feed_counts={}
    for n in range(1,3001):
        symbol=symbols[(n-1)%15]
        kind=('quote','order','transaction')[((n-1)//15)%3]
        feed={'quote':FeedKind.L2_QUOTE,'order':FeedKind.L2_ORDER,'transaction':FeedKind.L2_TRANSACTION}[kind]
        key=symbol,feed;feed_counts[key]=feed_counts.get(key,0)+1
        now=base+n*1_000_000
        if kind=='quote':
            event=L2BookEvent(now,kind,bids=tuple(PriceLevel(10-j*.01,100+n) for j in range(10)),
                asks=tuple(PriceLevel(11+j*.01,100+n) for j in range(10)))
        elif kind=='order':
            event=L2BookEvent(now,kind,price=10,quantity=100,order_id=str(n),direction=1,order_type=1)
        else:
            event=L2BookEvent(now,kind,price=10,quantity=100,buy_order_id=str(n-15),trade_flag=1,trade_type=0)
        facts.append(replace(_raw(n,feed_counts[key],feed,event),symbol=symbol,received_at_utc_ns=now,
            raw_payload=json.dumps(dict(vendor_payload=dict(time=now//1_000_000,volume=100))).encode()))

    if args.memory:
        import tracemalloc
        tracemalloc.start()
    rounds=[]
    for round_id in range(10 if args.memory else 4):
        day=(date(2026,11,16)+timedelta(days=round_id if args.memory else 0)).isoformat()
        offset=timestamp(day,13)-base
        digest=sha256();count=0
        def emit(stream,payload):
            nonlocal count
            assert stream=='l2_book'
            count+=1
            digest.update(json.dumps(payload,sort_keys=True,separators=(',',':')).encode())
            return True
        lane=L2Lane(day=day,symbols=symbols,admission=SimpleNamespace(accept=lambda **_:True),
            emit=emit,persist=lambda *_:True,incident=lambda *_:None,publish_raw_latest=False,
            tail_diagnostics=True,quality_diagnostics=True,quality_policy=policy)
        times=[]
        for fact in facts:
            if args.memory:
                now=fact.received_at_utc_ns+offset
                fact=replace(fact,source_generation=round_id+1,source_session_id=f'session-{round_id}',
                    received_at_utc_ns=now,l2_book_event=replace(fact.l2_book_event,event_time_ns=now),
                    raw_payload=json.dumps(dict(vendor_payload=dict(time=now//1_000_000,volume=100))).encode())
            start=time.perf_counter_ns();lane.ingest(fact,fact.received_at_utc_ns)
            times.append(time.perf_counter_ns()-start)
        population=lane.population_metrics()
        assert count==len(facts) and population['consistent'] and population['complete_timing']
        assert population['admitted_total']==len(facts)
        result=dict(round=round_id,day=day,inputs=len(facts),books=count,digest=digest.hexdigest(),
            caller_mean_ns=int(statistics.mean(times)),caller_p99_ns=sorted(times)[(99*len(times)+99)//100-1],
            caller_max_ns=max(times),caller_ge_1ms=sum(t>=1_000_000 for t in times),first_ns=times[0],
            caller_slowest_source_sequence=times.index(max(times))+1,
            worker=population['admitted_histogram'],
            fit=dict(lane.stage_histograms['fit']),detail_bytes=population['detail_bytes'])
        result['caller_slowest_retained_evidence']=[row for row in lane.observations.maxima_details()
            if row.get('source_sequence')==result['caller_slowest_source_sequence']]
        lane.clear()
        assert not lane.books and not lane.seen and not lane.fitter._states
        del lane
        gc.collect()
        if args.memory:result['post_cleanup_traced_bytes']=tracemalloc.get_traced_memory()[0]
        rounds.append(result)
    if not args.memory:assert len({item['digest'] for item in rounds})==1
    result=dict(scope='offline_synthetic; caller_total_includes_diagnostics_and_test_digest; not_market_or_WS_PASS',
        checkout=str(args.checkout.resolve()),gc_enabled=gc.isenabled(),symbols=len(symbols),rounds=rounds)
    if args.memory:
        # The fixed first two rounds warm global observers/caches. Retain all
        # rounds, including first-event timing; this bound is only a leak test.
        values=[item['post_cleanup_traced_bytes'] for item in rounds[2:]]
        result['post_cleanup_growth_bytes']=max(values)-min(values)
        result['memory_bound_pass']=result['post_cleanup_growth_bytes']<256*1024
        assert result['memory_bound_pass']
    args.output.parent.mkdir(parents=True,exist_ok=True)
    with args.output.open('x',encoding='utf-8') as handle:json.dump(result,handle,indent=2)
    print(json.dumps(result))


if __name__=='__main__':main()
