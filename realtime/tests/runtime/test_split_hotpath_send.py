"""Same-event local receive to WS-call boundary, distinct from cache age."""
from realtime.split_runtime.gateway import GatewayPool


def book(n=1):return dict(symbol='600900.SH',source_generation=1,book_sequence=n,
                          quality='PARTIAL',quality_reasons=[],bids=[],asks=[])


def test_exact_one_ms_fails_and_unknown_boot_is_not_a_sample():
    pool=GatewayPool()
    trace=dict(boot_id='boot',input_mono_ns=10,event_key='event',book_sequence=1)
    pool.publish('l2_book',book(),trace=trace)
    key=('l2_book','600900.SH','')
    pool.observe_book_send(key,pool.version,1_000_010,boot_id='boot',initial=False)
    assert pool.hotpath_metrics()['streaming']['ge_1ms']==1
    pool.observe_book_send(key,pool.version,1_000_011,boot_id='other',initial=False)
    assert pool.hotpath_metrics()['unverified']==1


def test_initial_cache_and_missing_trace_are_separate_and_never_fake_fast():
    pool=GatewayPool();key=('l2_book','600900.SH','')
    pool.publish('l2_book',book(),trace=dict(boot_id='boot',input_mono_ns=10,event_key='e',book_sequence=1))
    pool.observe_book_send(key,pool.version,11,boot_id='boot',initial=True)
    assert pool.hotpath_metrics()['initial_cache']['count']==1
    assert pool.hotpath_metrics()['streaming']['count']==0
    pool.publish('l2_book',book(2))
    pool.observe_book_send(key,pool.version,12,boot_id='boot',initial=False)
    assert pool.hotpath_metrics()['unverified']==1
    assert pool.hotpath_metrics()['streaming']['count']==0


def test_payload_and_budget_unchanged_and_diagnostics_are_bounded():
    pool=GatewayPool();payload=book()
    pool.publish('l2_book',payload,trace={'large':'x'*2049})
    assert pool.current('l2_book',{'600900.SH'},())[0][1][1]['symbol']=='600900.SH'
    assert '_timing' not in payload
    assert pool.hotpath_metrics()['trace_rejected']==1
    assert pool.used_bytes==sum(len(item[2]) for item in pool.values.values())
    pool.clean()
    assert pool.used_bytes==0 and not pool.book_traces
