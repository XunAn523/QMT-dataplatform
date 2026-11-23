import pytest
from scripts.verify.join_fit_attribution import join,InvalidTrace


def fixture():
    common=dict(source_session_id='s',source_generation=1,source_sequence=16,symbol='600900.SH',
                feed_kind='l2_quote',callback_wall_ns=10**18,clock='server_monotonic_ns',boot_id='boot')
    source=dict(common,schema='source-fit-boundaries.v1',pid=1,replica='owner',
                timestamps_ns=dict(callback_enter=100,source_enqueue_boundary=200,
                                   source_dequeue=1200000,source_send_begin=1250000))
    worker=dict(common,schema='worker-fit-boundaries.v1',pid=2,replica='r0',publish_wall_ns=10**18+1500000,
                deterministic_sample=True,timestamps_ns=dict(callback_enter=100,worker_decode_begin=1300000,
                worker_decode_end=1350000,normalize_end=1400000,fit_end=1450000,publish_end=1500000))
    return source,worker


def run(s,w):return join(s,w,start_ns=10**18-1,end_ns=10**18+10**9,replicas=['r0'])


def test_same_event_join_identifies_source_queue_wait():
    s,w=fixture();r=run([s],[w])
    assert r['trace_verdict']=='FAIL' and r['joined_events']==1
    assert r['slow_event_examples'][0]['largest_stage']=='source_queue_wait'
    assert r['full_population_verdict']=='UNVERIFIED'


def test_unmatched_sample_not_silently_invented():
    _,w=fixture();r=run([],[w])
    assert r['trace_verdict']=='UNVERIFIED' and r['unmatched_deterministic_worker_events']==1


def test_cross_boot_and_duplicate_inputs_rejected():
    s,w=fixture();w['boot_id']='other'
    with pytest.raises(InvalidTrace,match='cross_boot'):run([s],[w])
    s,w=fixture()
    with pytest.raises(InvalidTrace,match='duplicate_source'):run([s,s],[w])


def test_boundaries_crossing_window_not_included():
    s,w=fixture();w['publish_wall_ns']=10**18+10**9
    assert run([s],[w])['excluded_worker_events']==1
