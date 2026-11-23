import json
import pytest
from scripts.verify import analyze_precise_fit_latency as a


def row(stages=None,sequence=1):
    durations=stages or [100]*8
    stamps=[10_000_000_000_000_001]
    for ns in durations:stamps.append(stamps[-1]+ns)
    return dict(schema='server-fit-trace.v1',clock='server_monotonic_ns',
                source_boot_id='boot',worker_boot_id='boot',source_pid=1,worker_pid=2,
                source_session_id='source',source_generation=1,source_sequence=sequence,
                symbol='600900.SH',feed_kind='l2_quote',callback_wall_ns=10**18,
                publish_wall_ns=10**18+sum(durations),
                worker_replica='r0',timestamps_ns=dict(zip(a.POINTS,stamps)))


def analyze(rows):return a.analyze(rows,window_start_ns=10**18-1,window_end_ns=10**18+10**12,replicas=['r0'],minimum_samples=1)


@pytest.mark.parametrize('elapsed,verdict',[(999999,'PASS'),(1000000,'FAIL'),(1000001,'FAIL')])
def test_exact_strict_boundary_without_float_loss(elapsed,verdict):
    result=analyze([row([elapsed]+[0]*7)])
    assert result['trace_verdict']==verdict
    assert result['per_replica']['r0']['callback_to_publish']['max_ns']==elapsed
    assert result['full_population_verdict']=='UNVERIFIED'


def test_upstream_wait_can_fail_when_worker_is_fast():
    r=analyze([row([10000,1200000,10000,10000,10000,10000,10000,10000])])
    assert r['trace_verdict']=='FAIL'
    assert r['slow_event_examples'][0]['largest_stage']=='source_queue_wait'
    assert r['per_replica']['r0']['fit']['max_ns']==10000


def test_total_can_fail_without_any_single_stage_exceeding_1ms():
    r=analyze([row([150000]*8)])
    assert r['trace_verdict']=='FAIL'
    assert all(r['per_replica']['r0'][s]['ge_1ms']==0 for s in a.STAGES)
    assert sum(r['slow_event_examples'][0]['stages_ns'].values())==1200000


@pytest.mark.parametrize('change,reason',[
    ({'clock':'client_wall_ns'},'server_trace_schema'),
    ({'worker_boot_id':'other'},'cross_boot'),
    ({'worker_replica':'unknown'},'unexpected_replica'),
    ({'source_sequence':True},'invalid_source_sequence'),
])
def test_bad_identity_or_clock_rejected(change,reason):
    r=row();r.update(change)
    with pytest.raises(a.InvalidTrace,match=reason):analyze([r])


def test_missing_boundaries_not_reconstructed_from_histograms():
    r=row();r['timestamps_ns'].pop(a.POINTS[2])
    with pytest.raises(a.InvalidTrace,match='missing_or_inexact'):analyze([r])


def test_nonmonotonic_duplicate_and_generation_changes_rejected():
    r=row();r['timestamps_ns']['fit_end']=1
    with pytest.raises(a.InvalidTrace,match='non_monotonic'):analyze([r])
    with pytest.raises(a.InvalidTrace,match='duplicate'):analyze([row(),row()])
    r=row(sequence=2);r['worker_pid']=3
    with pytest.raises(a.InvalidTrace,match='generation_changed'):analyze([row(),r])


def test_no_data_or_missing_replica_is_not_pass():
    assert analyze([])['trace_verdict']=='UNVERIFIED'
    r=a.analyze([row()],window_start_ns=10**18-1,window_end_ns=10**18+10**12,replicas=['r0','r1'],minimum_samples=1)
    assert r['trace_verdict']=='UNVERIFIED'


def test_window_filter_does_not_import_outside_events():
    r=row();r['callback_wall_ns']=10**18+10**12+1;r['publish_wall_ns']=r['callback_wall_ns']+800
    assert analyze([r])['per_replica']['r0']['callback_to_publish']['samples']==0


def test_event_crossing_end_boundary_is_excluded():
    r=row();r['publish_wall_ns']=10**18+10**12
    assert analyze([r])['excluded_outside_window']==1


def test_missing_or_nonmapping_timestamps_are_not_pass():
    r=row();r['timestamps_ns']=None
    with pytest.raises(a.InvalidTrace,match='missing_or_inexact'):analyze([r])


def test_quantile_and_slow_ring_are_bounded():
    rows=[row([1000000]+[0]*7,sequence=i+1) for i in range(150)]
    r=analyze(rows)
    assert len(r['slow_event_examples'])==128
    assert r['per_replica']['r0']['callback_to_publish']['ge_1ms']==150


def test_cli_bad_trace_outputs_unverified_and_preserves_input(tmp_path):
    source=tmp_path/'input.jsonl';source.write_text(json.dumps({'schema':'histogram'}))
    original=source.read_bytes();output=tmp_path/'report.json'
    assert a.main(['--input',str(source),'--output',str(output),'--start','2026-10-20T13:15:00+08:00',
                   '--end','2026-10-20T15:00:00+08:00','--replicas','r0','r1'])==2
    assert json.loads(output.read_text())['trace_verdict']=='UNVERIFIED'
    assert source.read_bytes()==original
    with pytest.raises(a.InvalidTrace,match='output_must_be_new'):
        a.main(['--input',str(source),'--output',str(source),'--start','2026-10-20T13:15:00+08:00',
                '--end','2026-10-20T15:00:00+08:00','--replicas','r0'])
