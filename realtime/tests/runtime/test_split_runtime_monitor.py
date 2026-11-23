import json

from realtime.split_runtime.monitor import evaluate


def test_evidence_failure_cannot_be_hidden_by_ready_or_latency_sample(tmp_path):
    commit, now = 'a' * 40, 123456789000
    for lane in ('l1', 'l2', 'gateway'):
        value = dict(release=commit, ready=True, sampled_at_utc_ns=now,
                     stats=dict(fitted=100, callback_missing=0, callback_ge_1ms=0))
        (tmp_path / ('status-' + lane + '.json')).write_text(json.dumps(value))
    result = evaluate(tmp_path, commit, now_ns=now)
    assert result['passed'] and result['latency_every_event_lt_1ms'] == 'PASS'
    assert result['acceptance_ready'] is False and result['market_correctness'] == 'UNVERIFIED'
    path = tmp_path / 'status-l2.json'
    value = json.loads(path.read_text())
    value['evidence_failed'] = True
    path.write_text(json.dumps(value))
    assert not evaluate(tmp_path, commit, now_ns=now)['passed']


def test_production_split_monitor_tracks_each_release_and_actual_restart(tmp_path):
    from realtime.split_runtime.monitor import deployed_evidence
    now=123456789000
    approved={f'data-platform-realtime-split@{lane}.service':('b' if lane=='l2' else 'a')*40 for lane in ('l1','l2','gateway')}
    states={}
    for i,(unit,sha) in enumerate(approved.items(),1):
        lane=unit.split('@')[1].split('.')[0]
        states[unit]=dict(MainPID=str(i),NRestarts='0',ExecMainStartTimestampMonotonic='1',unit_sha256='x',
                          ActiveState='active',pythonpath='/opt/data-platform/releases/'+sha,release=None)
        (tmp_path/('status-'+lane+'.json')).write_text(json.dumps(dict(pid=i,release=sha,sampled_at_utc_ns=now,
            stats=dict(fitted=10,callback_missing=0,callback_ge_1ms=1),evidence_failed=False)))
    first=deployed_evidence(tmp_path,approved,state_reader=states.__getitem__,now_ns=now)
    assert all(first['checks'].values()) and first['latency_every_event_lt_1ms']=='FAIL'
    states={unit:dict(value) for unit,value in states.items()}
    target='data-platform-realtime-split@l2.service'
    states[target]['NRestarts']='1'
    second=deployed_evidence(tmp_path,approved,first,state_reader=states.__getitem__,now_ns=now)
    assert second['changed_units']==[target]
    assert second['baseline_available']
    path = tmp_path / 'status-l1.json'
    sample = json.loads(path.read_text())
    sample.update(bar_worker=dict(failed=False), bar_worker_live=False)
    path.write_text(json.dumps(sample))
    assert not deployed_evidence(tmp_path, approved, state_reader=states.__getitem__, now_ns=now)['checks']['l1_receive_bar_pipeline']
    sample.update(bar_worker_live=True, bar_epoch_current=False)
    path.write_text(json.dumps(sample))
    assert not deployed_evidence(tmp_path, approved, state_reader=states.__getitem__, now_ns=now)['checks']['l1_receive_bar_pipeline']
    sample.update(bar_epoch_current=True, ready=True)
    path.write_text(json.dumps(sample))
    assert deployed_evidence(tmp_path, approved, state_reader=states.__getitem__, now_ns=now)['checks']['l1_receive_bar_pipeline']
    sample.update(ready=False)
    path.write_text(json.dumps(sample))
    assert not deployed_evidence(tmp_path, approved, state_reader=states.__getitem__, now_ns=now)['checks']['l1_receive_bar_pipeline']
