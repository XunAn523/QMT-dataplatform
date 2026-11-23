from copy import deepcopy
from realtime.tests.runtime.test_book_generation_quality import generated


def healthy():
    return dict(worker_alive=True,delivery=dict(pending_rows=0,volatile_unpersisted_rows=0,
        worker_failed=False,sync_confirmed_at_utc_ns=1),failure_evidence=dict(
        current_healthy=True,failure_attempts_total=3))


def test_audit_failure_is_a_diagnostic_not_a_generation_failure():
    from realtime.split_runtime.l2_evidence_health import decorate_book
    original=generated();before=deepcopy(original)
    result=decorate_book(original,False)
    assert original==before and result['quality']=='COMPLETE' and result['quality_reasons']==[]
    assert 'AUDIT_EVIDENCE_UNAVAILABLE' in result['diagnostic_reasons']
    assert result['bids']==original['bids'] and result['book_sequence']==original['book_sequence']
    assert decorate_book(original,True) is original


def test_current_health_recovers_only_after_confirmed_delivery_and_sync():
    from realtime.split_runtime.l2_evidence_health import evaluate
    e=healthy();observed=dict(current_healthy=True,failure_attempts_total=2)
    def view():return evaluate(hard_failure=False,exceptions=e,book=observed,status=observed,
                              workers_alive=True)
    e['delivery']['pending_rows']=1;assert not view()['current_healthy']
    e['delivery']['pending_rows']=0;e['delivery']['sync_confirmed_at_utc_ns']=None
    assert not view()['current_healthy']
    e['delivery']['sync_confirmed_at_utc_ns']=2
    assert view()['current_healthy'] and view()['historical_failure_attempts_total']==7
    observed['current_healthy']=False;assert not view()['current_healthy']
    observed['current_healthy']=True;assert view()['current_healthy']


def test_unpersisted_hard_loss_never_disappears_when_queues_drain():
    from realtime.split_runtime.l2_evidence_health import evaluate
    e=healthy();observer=dict(current_healthy=True,failure_attempts_total=0)
    result=evaluate(hard_failure=True,exceptions=e,book=observer,status=observer,workers_alive=True)
    assert not result['current_healthy'] and 'INCOMPLETE_OR_REJECTED_EVIDENCE' in result['reasons']
