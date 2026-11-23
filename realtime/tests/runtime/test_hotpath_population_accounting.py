from dataclasses import replace
from types import SimpleNamespace
import pytest
from realtime.split_runtime.l2 import L2Lane
from realtime.streaming.contracts import FeedKind,L2BookEvent,PriceLevel
from realtime.tests.streaming.test_l2_book import _raw
from realtime.split_runtime.protocol import timestamp


def test_admitted_no_output_and_early_return_inputs_are_not_lost():
    now=timestamp('2026-11-05',10)
    raw=_raw(1,1,FeedKind.L2_QUOTE,L2BookEvent(event_time_ns=now,kind='quote',
        bids=(PriceLevel(10,100),),asks=(PriceLevel(11,100),)))
    lane=L2Lane(day='2026-11-05',symbols=(raw.symbol,),admission=SimpleNamespace(accept=lambda **_:True),
        emit=lambda *_:True,persist=lambda *_:True,incident=lambda *_:None,tail_diagnostics=True)
    lane.fitter.apply=lambda _:None
    lane.ingest(raw,now)
    lane.ingest(raw,now)
    with pytest.raises(ValueError):lane.ingest(replace(raw,symbol='600001.SH'),now)
    value=lane.population_metrics()
    assert value['input_total']==3 and value['admitted_total']==1
    assert value['outcomes']['valid_no_output']==1
    assert value['outcomes']['duplicate']==1 and value['outcomes']['error']==1
    assert value['admitted_histogram']['count']==1
    assert value['consistent']
    assert lane.stats['stage_fit_count']==1
    assert any('fit' in row['stages'] for row in lane.tail_snapshot()['records'])


def test_projection_fast_path_keeps_custom_mapping_real_values_and_rejects_bool():
    from collections import UserDict
    from fractions import Fraction
    from realtime.streaming.public_book_projection import _levels,BookProjectionError
    assert _levels([UserDict(level=1,price=Fraction(21,2),quantity=3)]) == [dict(level=1,price=Fraction(21,2),quantity=3)]
    with pytest.raises(BookProjectionError):_levels([dict(level=1,price=True,quantity=3)])


def test_monitor_includes_no_output_inputs_in_worker_and_callback_population():
    from realtime.split_runtime.hotpath import InputObservations
    from realtime.split_runtime.monitor_contracts import current_latency
    observer=InputObservations(('600900.SH',),details_enabled=False)
    before=dict(pid=1,release='a'*40,input_population=observer.metrics())
    for _ in range(120):
        observer.record(outcome='valid_no_output',admitted=True,elapsed_ns=100,cpu_ns=20,
            callback_elapsed_ns=200,identity={},stages={})
    after=dict(pid=1,release='a'*40,input_population=observer.metrics())
    result=current_latency(after,before,phase='MARKET')
    assert result['worker']['new_samples']==120 and result['worker']['status']=='PASS'
    assert result['callback']['new_samples']==120 and result['callback']['status']=='PASS'
    assert result['p99']['status']=='PASS'
    after['input_population']['consistent']=False
    assert current_latency(after,before,phase='MARKET')['worker']['status']=='UNVERIFIED'


def test_gateway_attempt_delivery_and_latest_coalescing_are_different_counts():
    from realtime.split_runtime.gateway import GatewayPool
    pool=GatewayPool();key=('l2_book','600900.SH','')
    def book(n):return dict(symbol=key[1],book_sequence=n,quality='PARTIAL',quality_reasons=[],bids=[],asks=[])
    for n in range(1,6):pool.publish('l2_book',book(n))
    item=pool.values[key]
    pool.observe_book_send(key,item[0],100,publication=item,previous_ordinal=(item.epoch,1))
    pool.book_send_finished(False)
    counts=pool.book_population_metrics()
    assert counts['pool_updates']==5 and counts['send_attempts']==counts['send_failed']==1
    assert counts['coalesced_versions']==3 and counts['inflight_attempts']==0


def test_slow_stage_gc_context_survives_rolling_detail_eviction():
    from realtime.split_runtime.hotpath import InputObservations
    observer=InputObservations(('600900.SH',),max_records=1)
    identity=dict(symbol='600900.SH',feed_kind='l2_quote',source_sequence=1,
        raw_payload_sha256='a'*64,native_thread_id=42,process_gc_overlap_ns=200)
    observer.record(outcome='fitted',admitted=True,elapsed_ns=2000,cpu_ns=1000,identity=identity,
        stages={'fit':dict(wall_ns=1000,cpu_ns=900,gc_same_thread_ns=200,gc_collections=1,
                           gc_gen0=0,gc_gen1=0,gc_gen2=1)})
    observer.record(outcome='fitted',admitted=True,elapsed_ns=3000,cpu_ns=1000,
        identity=dict(identity,source_sequence=2),stages={})
    assert observer.details()[0]['source_sequence']==2
    retained=next(x for x in observer.maxima_details() if x['stage']=='fit')
    assert retained['source_sequence']==1 and retained['native_thread_id']==42
    assert retained['gc_context']==[200,1,0,0,1]
    assert observer.metrics()['detail_bytes']<=256*1024
