"""Same-event interval conservation, not sums of unrelated stage maxima."""
from copy import deepcopy
from types import SimpleNamespace

from realtime.split_runtime.gateway import GatewayPool
from realtime.function_public_gateway import FunctionPool


def book(n=1):
    return dict(symbol='600900.SH',source_generation=1,book_sequence=n,
                quality='PARTIAL',quality_reasons=[],bids=[],asks=[])


def trace():
    return dict(trace_version=2,boot_id='boot',input_mono_ns=10,
        worker_started_mono_ns=20,raw_projected_mono_ns=30,normalized_mono_ns=40,
        fit_started_mono_ns=50,fit_done_mono_ns=60,book_projected_mono_ns=70,
        publication_started_mono_ns=80,event_key='session:1:1:hash',
        source_session_id='session',source_generation=1,source_sequence=1,
        symbol='600900.SH',feed_kind='l2_quote',raw_payload_sha256='a'*64,
        worker_pid=100,worker_release='b'*40,book_sequence=1)


def publish(monkeypatch, pool, value=None, received=90):
    import realtime.split_runtime.gateway as module
    monkeypatch.setattr(module,'BOOT_ID','boot')
    monkeypatch.setattr(module.time,'monotonic_ns',lambda:100)
    pool.publish('l2_book',book(),trace=trace() if value is None else value,
                 received_mono_ns=received)
    return ('l2_book','600900.SH',''),pool.version


def test_same_event_stages_conserve_total_and_original_payload(monkeypatch):
    pool=GatewayPool();key,version=publish(monkeypatch,pool)
    pool.observe_book_send(key,version,1_000_010,boot_id='boot')
    result=pool.precise_metrics()
    assert result['streaming']['complete']==1 and result['streaming']['unverified']==0
    stages=result['streaming']['stages']
    assert sum(v['total_ns'] for v in stages.values())==1_000_000
    assert stages['pool_to_ws_call']['ge_1ms']==0
    assert pool.hotpath_metrics()['streaming']['ge_1ms']==1
    assert all(v['count']==1 for v in stages.values())
    maxima=pool.precise_maxima()
    assert maxima['streaming']['hotpath']['event_key']==trace()['event_key']
    assert maxima['streaming']['hotpath']['gateway_pid']>0
    assert maxima['streaming']['hotpath']['stages_ns']['fit']==10
    assert pool.values[key][1]==book()


def test_old_trace_and_cross_boot_never_make_precise_pass(monkeypatch):
    pool=GatewayPool();old=dict(boot_id='boot',input_mono_ns=10,event_key='old',book_sequence=1)
    key,version=publish(monkeypatch,pool,old)
    pool.observe_book_send(key,version,110,boot_id='boot')
    assert pool.hotpath_metrics()['streaming']['count']==1  # existing metric retained
    assert pool.precise_metrics()['streaming']['complete']==0
    assert pool.precise_metrics()['streaming']['unverified']==1
    pool=GatewayPool();bad=trace();bad['boot_id']='other'
    key,version=publish(monkeypatch,pool,bad)
    pool.observe_book_send(key,version,110,boot_id='boot')
    assert pool.precise_metrics()['streaming']['unverified']==1


def test_initial_cache_separate_invalid_order_rejected_and_snapshot_detached(monkeypatch):
    pool=GatewayPool();bad=trace();bad['fit_done_mono_ns']=500
    key,version=publish(monkeypatch,pool,bad)
    pool.observe_book_send(key,version,110,boot_id='boot',initial=True)
    result=pool.precise_metrics()
    assert result['initial_cache']['unverified']==1
    assert result['streaming']['attempts']==0
    assert result['initial_cache']['reasons']['boundary_order_invalid']==1
    result['initial_cache']['stages']['fit']['buckets'][0]=999
    assert pool.precise_metrics()['initial_cache']['stages']['fit']['buckets'][0]==0


def test_function_gateway_passes_its_own_receive_boundary(monkeypatch):
    import realtime.split_runtime.gateway as module
    monkeypatch.setattr(module,'BOOT_ID','boot')
    monkeypatch.setattr(module.time,'monotonic_ns',lambda:100)
    core=FunctionPool('l2_features')
    msg=SimpleNamespace(topic='split.l2',producer_replica_id='split-l2',producer_boot_epoch='test-owner',gap_start=None,
        received_mono_ns=90,payload=dict(kind='data',stream='l2_book',payload=book(),timing=trace()))
    original=deepcopy(msg.payload)
    core.deliver(msg)
    item=core.pool.values[('l2_book','600900.SH','')]
    assert item.trace['gateway_received_mono_ns']==90
    assert item.trace['input_mono_ns']==10 and msg.payload==original


def test_precise_maxima_bounded_and_coalesced_old_version_keeps_its_trace(monkeypatch):
    pool=GatewayPool();key,version=publish(monkeypatch,pool)
    old=pool.values[key]
    for n in range(2,100):
        value=trace();value.update(book_sequence=n,source_sequence=n,event_key=f'e{n}')
        pool.publish('l2_book',book(n),trace=value,received_mono_ns=90)
    pool.observe_book_send(key,version,110,boot_id='boot',publication=old)
    assert pool.precise_metrics()['streaming']['complete']==1
    assert pool.precise_maxima()['streaming']['hotpath']['book_sequence']==1
    assert sum(len(v) for v in pool.precise_maxima().values())<=24
    assert pool.trace_bytes<=512*1024


def test_window_stage_deltas_do_not_fabricate_window_max_or_exact_p99(monkeypatch):
    from realtime.split_runtime.precise_attribution import precise_gateway_window
    pool=GatewayPool();key,version=publish(monkeypatch,pool)
    def health():return dict(pid=1,release='a'*40,boot_id='boot',book_send_attribution=pool.precise_metrics())
    before=health()
    pool.observe_book_send(key,version,1_000_100,boot_id='boot')
    after=health()
    result=precise_gateway_window(after,before,phase='MARKET')
    assert result['status']=='AVAILABLE'
    assert result['scopes']['streaming']['stages']['pool_to_ws_call']['ge_1ms']==1
    assert result['scopes']['streaming']['stages']['fit']['exact_p99_ns'] is None
    assert result['scopes']['streaming']['stages']['fit']['exact_window_max_ns'] is None
    after['boot_id']='new'
    assert precise_gateway_window(after,before,phase='MARKET')['reason']=='no_same_generation_window'
    after['boot_id']='boot';after['book_send_attribution']['streaming']['stages']['fit']['count']=0
    assert precise_gateway_window(after,before,phase='MARKET')['status']=='UNVERIFIED'


def test_real_lane_trace_has_exact_identity_and_fit_boundaries(monkeypatch):
    from dataclasses import replace
    from realtime.tests.runtime.test_split_l2_stage_timing import run
    import realtime.split_runtime.l2 as module
    monkeypatch.setattr(module,'BOOT_ID','boot')
    # The existing deterministic fixture has no ingress metadata: wrap its raw
    # input only to supply the already-existing transport receive boundary.
    original=module.L2Lane.ingest
    def ingest(self,raw,now):
        return original(self,replace(raw,metadata={**raw.metadata,'_split_input_received_mono_ns':4_000_000}),now)
    monkeypatch.setattr(module.L2Lane,'ingest',ingest)
    lane=run(monkeypatch,callback=3_000_000)
    row=lane.publication_trace
    assert row['trace_version']==2 and row['worker_pid']>0
    assert row['fit_done_mono_ns']-row['fit_started_mono_ns']==1_000_000
    assert row['symbol'] in row['event_key'] and row['feed_kind'] in row['event_key']
    assert len(row['raw_payload_sha256'])==64 and row['input_mono_ns']==4_000_000


def test_maximum_records_fit_existing_health_budget_and_omission_is_explicit():
    import json
    from realtime.split_runtime.precise_attribution import PreciseBookAttribution,BOUNDARIES
    evidence=PreciseBookAttribution()
    for initial in (False,True):
        for selected in range(10):
            row=dict(trace(),gateway_pid=2,gateway_boot_id='boot',padding='x'*1800)
            value=10
            for n,key in enumerate(BOUNDARIES[:-1]):
                row[key]=value
                value+=10_000 if n==selected else 10
            evidence.record(row,value,boot_id='boot',initial=initial)
    metrics=evidence.metrics()
    assert metrics['maximum_records_bytes']<=40960
    assert len(json.dumps(evidence.wire_records()).encode())<45000
    assert len(json.dumps(dict(metrics=metrics,records=evidence.wire_records())).encode())<60000
    assert metrics['maximum_records_omitted_total']==0
    from realtime.split_runtime.precise_attribution import decode_maximum_records
    assert decode_maximum_records(evidence.wire_records())==evidence.records()
