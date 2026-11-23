"""Per-generation deltas must survive cancellation in the legacy sum."""
from copy import deepcopy
from realtime.split_runtime.gap_attribution import input_gap_window, process_metric_binding


RAW='raw-worker/r0'
L2='l2-worker/blue-s0-r0'


def identity(pid):
    return dict(unit=f'unit-{pid}',pid=pid,boot_id='boot',start_ticks=pid*10,
                release='a'*40,unit_start_mono_us=str(pid*100))


def metrics(raw=10,l2=9,raw_age=0):
    return '\n'.join((
        f'data_platform_realtime_input_gap_total{{replica="r0",role="raw-worker"}} {raw}',
        f'data_platform_realtime_role_up{{role="raw-worker",replica="r0"}} 1',
        f'data_platform_realtime_telemetry_age_seconds{{role="raw-worker",replica="r0"}} {raw_age}',
        f'data_platform_realtime_input_gap_total{{role="l2-worker",replica="blue-s0-r0"}} {l2}',
        'data_platform_realtime_role_up{role="l2-worker",replica="blue-s0-r0"} 1',
        'data_platform_realtime_telemetry_age_seconds{role="l2-worker",replica="blue-s0-r0"} 0'))


def test_reset_and_other_component_growth_never_cancel():
    bindings={RAW:identity(1),L2:identity(2)}
    before=input_gap_window(metrics(),None,bindings=bindings)
    changed=deepcopy(bindings);changed[L2]=identity(3)
    after=input_gap_window(metrics(raw=12,l2=7),before,bindings=changed)
    assert before['legacy_aggregate_total']==after['legacy_aggregate_total']==19
    assert after['components'][RAW]['gap_events_delta']==2
    assert after['components'][L2]['gap_events_delta'] is None
    assert after['components'][L2]['reason']=='generation_changed'
    assert after['new_gap_detected'] is True
    assert after['missing_sequence_count'] is None


def test_first_sample_stale_missing_identity_and_counter_reset_are_unverified():
    bindings={RAW:identity(1),L2:identity(2)}
    first=input_gap_window(metrics(),None,bindings=bindings)
    assert first['status']=='UNVERIFIED'
    valid=input_gap_window(metrics(raw=11),first,bindings=bindings)
    assert valid['status']=='AVAILABLE' and valid['gap_events_delta']==1
    stale=input_gap_window(metrics(raw_age=16),first,bindings=bindings)
    assert stale['components'][RAW]['reason']=='telemetry_stale_or_missing'
    unknown=input_gap_window(metrics(),first,bindings={L2:identity(2)})
    assert unknown['components'][RAW]['reason']=='process_identity_unverified'
    reset=input_gap_window(metrics(raw=1),first,bindings=bindings)
    assert reset['components'][RAW]['reason']=='counter_reset_same_generation'
    assert reset['status']=='UNVERIFIED'


def test_labels_not_discarded_missing_series_and_duplicate_series_rejected():
    bindings={RAW:identity(1),L2:identity(2)}
    first=input_gap_window(metrics(),None,bindings=bindings)
    one='\n'.join(row for row in metrics().splitlines() if 'l2-worker' not in row)
    after=input_gap_window(one,first,bindings=bindings)
    assert after['removed_series']==[L2] and after['status']=='UNVERIFIED'
    duplicate=metrics()+'\n'+metrics().splitlines()[0]
    assert input_gap_window(duplicate,first,bindings=bindings)['issues']
    assert first['components'][RAW]['topic'] is None
    assert first['components'][RAW]['topic_status']=='UNVERIFIED_NOT_EXPORTED'


def test_proc_identity_uses_only_allowlisted_environment_and_same_start(tmp_path):
    proc=tmp_path/'123';proc.mkdir()
    # Field 22 starttime: 19th after state (field 3).
    (proc/'stat').write_text('123 (worker with spaces) S '+'0 '*18+'456 0')
    (proc/'cmdline').write_bytes(b'python\0-m\0realtime.runtime.role_service\0--role\0l2-worker\0')
    (proc/'environ').write_bytes(b'SECRET_TOKEN=must-not-escape\0DATA_PLATFORM_REALTIME_DEPLOY_COLOR=blue\0'
        b'DATA_PLATFORM_REALTIME_SHARD_INDEX=0\0DATA_PLATFORM_REALTIME_REPLICA_INDEX=1\0'
        b'DATA_PLATFORM_REALTIME_RELEASE_COMMIT='+b'a'*40+b'\0')
    bound=process_metric_binding('test.service',dict(MainPID='123',ExecMainStartTimestampMonotonic='12'),
        'a'*40,'boot',proc_root=tmp_path)
    assert bound['series']=='l2-worker/blue-s0-r1'
    assert bound['identity']['start_ticks']==456 and 'must-not-escape' not in str(bound)


def test_live_route_environment_matches_existing_gateway_replica_contract(tmp_path):
    proc=tmp_path/'123';proc.mkdir()
    (proc/'stat').write_text('123 (worker) S '+'0 '*18+'456 0')
    (proc/'cmdline').write_bytes(b'python\0-m\0realtime.runtime.role_service\0--role\0ws-gateway\0')
    (proc/'environ').write_bytes(b'DATA_PLATFORM_REALTIME_DEPLOY_COLOR=blue\0'
        b'DATA_PLATFORM_REALTIME_REPLICA_INDEX=1\0DATA_PLATFORM_REALTIME_WS_ROUTE=/ws/l2-book\0'
        b'DATA_PLATFORM_REALTIME_RELEASE_COMMIT='+b'a'*40+b'\0')
    bound=process_metric_binding('test.service',dict(MainPID='123',ExecMainStartTimestampMonotonic='12'),
        'a'*40,'boot',proc_root=tmp_path)
    assert bound['series']=='ws-gateway/blue-r1-l2-book'


def test_monitor_reuses_metric_payload_and_rejects_ambiguous_bindings(monkeypatch):
    from scripts.verify.monitor_realtime_production import component_input_gap
    import realtime.split_runtime.gap_attribution as module
    monkeypatch.setattr(module,'process_metric_binding',lambda unit,*args:dict(series=RAW,identity=identity(1)))
    result=component_input_gap(metrics(),None,units={'a':{},'b':{}},releases={},boot_id='boot')
    assert result['components'][RAW]['identity'] is None
    assert result['status']=='UNVERIFIED'
