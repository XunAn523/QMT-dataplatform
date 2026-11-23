from realtime.split_runtime.hotpath import InputObservations


def test_every_input_count_and_strict_boundary_have_bounded_details():
    observed=InputObservations(('600900.SH',),max_records=2,max_bytes=4096)
    for n,elapsed in enumerate((999999,1000000,2000000),1):
        observed.record(outcome='fitted',admitted=True,elapsed_ns=elapsed,cpu_ns=100,
            identity=dict(symbol='600900.SH',feed_kind='l2_quote',source_sequence=n,raw_payload_sha256='a'*64),
            stages={'fit':dict(wall_ns=elapsed,cpu_ns=100)})
    metrics=observed.metrics()
    assert metrics['consistent'] and metrics['admitted_histogram']['ge_1ms']==2
    assert metrics['details_retained']==2 and metrics['details_evicted']==1
    details=observed.details()
    assert len(details)==2 and all('raw_payload' not in row for row in details)
    assert details[-1]['stages']['fit']['wall_ns']==2000000
    assert metrics['detail_bytes']<=4096


def test_invalid_time_never_fabricates_a_fast_measurement():
    observed=InputObservations(('600900.SH',))
    observed.record(outcome='valid_no_output',admitted=True,elapsed_ns=-1,cpu_ns=0,identity={},stages={})
    value=observed.metrics()
    assert value['admitted_histogram']['count']==0 and value['invalid_timing']==1
    assert value['consistent']


def test_cold_first_event_and_each_feed_keep_stage_cpu_wall_and_hash():
    from dataclasses import replace
    from types import SimpleNamespace
    from realtime.split_runtime.l2 import L2Lane
    from realtime.streaming.contracts import FeedKind,L2BookEvent,PriceLevel
    from realtime.tests.streaming.test_l2_book import _raw
    from realtime.split_runtime.protocol import timestamp
    now=timestamp('2026-11-05',13)
    lane=L2Lane(day='2026-11-05',symbols=('600000.SH',),admission=SimpleNamespace(accept=lambda **_:True),
        emit=lambda *_:True,persist=lambda *_:True,incident=lambda *_:None,tail_diagnostics=True)
    raw=_raw(1,1,FeedKind.L2_QUOTE,L2BookEvent(event_time_ns=now,kind='quote',
        bids=(PriceLevel(10,100),),asks=(PriceLevel(11,100),)))
    lane.ingest(raw,now)
    value=lane.tail_snapshot()
    assert value['population']['admitted_histogram']['count']==1
    assert value['records'][0]['source_sequence']==1
    assert len(value['records'][0]['raw_payload_sha256'])==64
    assert set(value['records'][0]['stages'])==set(InputObservations.STAGES)
    assert value['full_event_history'] is False


def test_record_high_identity_survives_sample_ring_eviction():
    observed=InputObservations(('600900.SH',))
    for n in range(100):
        elapsed=9000000 if n==0 else 100
        observed.record(outcome='fitted',admitted=True,elapsed_ns=elapsed,cpu_ns=50,
            identity=dict(symbol='600900.SH',feed_kind='l2_quote',source_sequence=1 if n==0 else n*64,
                          raw_payload_sha256='a'*64),stages={'fit':dict(wall_ns=elapsed,cpu_ns=50)})
    assert all(row['source_sequence']!=1 for row in observed.details())
    maxima=observed.maxima_details()
    assert any(row['source_sequence']==1 and row['wall_ns']==9000000 for row in maxima)
    assert observed.metrics()['detail_bytes']<=256*1024
