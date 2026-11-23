from realtime.split_runtime.io_evidence import FailureObservations


def exception_metrics():
    return dict(failure_evidence=FailureObservations().snapshot(),worker_alive=True,
        delivery=dict(pending_rows=0,local_audit_pending=0,volatile_unpersisted_rows=0,
            worker_failed=False,sync_confirmed_at_utc_ns=123))


def test_recovered_io_history_does_not_latch_current_evidence_failed():
    from realtime.split_runtime.evidence_health import evaluate
    failures=FailureObservations();failures.observe('key',b'{}','UNCERTAIN')
    metrics=exception_metrics();metrics['failure_evidence']=failures.snapshot()
    assert evaluate(hard_failure=False,worker_failed=False,exceptions=metrics,status=None)['evidence_failed']
    failures.observe('key',b'{}','CONFIRMED');metrics['failure_evidence']=failures.snapshot()
    result=evaluate(hard_failure=False,worker_failed=False,exceptions=metrics,status=None)
    assert not result['evidence_failed'] and result['historical_failure_attempts_total']==1
    assert evaluate(hard_failure=True,worker_failed=False,exceptions=metrics,status=None)['evidence_failed']


def test_pending_or_unknown_delivery_proof_cannot_be_declared_recovered():
    from realtime.split_runtime.evidence_health import evaluate
    for key in ('pending_rows','local_audit_pending','volatile_unpersisted_rows'):
        metrics=exception_metrics();metrics['delivery'][key]=1
        assert evaluate(hard_failure=False,worker_failed=False,exceptions=metrics,status=None)['evidence_failed']
    metrics=exception_metrics();metrics['delivery']['sync_confirmed_at_utc_ns']=None
    assert evaluate(hard_failure=False,worker_failed=False,exceptions=metrics,status=None)['evidence_failed']
    metrics=exception_metrics();metrics['worker_alive']=False
    assert evaluate(hard_failure=False,worker_failed=False,exceptions=metrics,status=None)['evidence_failed']
    assert evaluate(hard_failure=False,worker_failed=True,exceptions=exception_metrics(),status=None)['evidence_failed']


def test_confirmed_newer_status_recovers_latest_only_status_failure():
    failures=FailureObservations(latest_state_keys=('l1','l1-epoch'))
    failures.observe('l1',b'{"time":1}','UNCERTAIN')
    failures.observe('l1',b'{"time":2}','CONFIRMED')
    result=failures.snapshot()
    assert result['current_healthy'] and result['failure_attempts_total']==1
