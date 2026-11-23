from threading import Thread
from realtime.split_runtime.io_evidence import FailureObservations


def test_contended_failure_snapshot_never_waits_or_claims_healthy():
    observations=FailureObservations()
    result=[]
    with observations.lock:
        reader=Thread(target=lambda:result.append(observations.snapshot(blocking=False)),daemon=True)
        reader.start();reader.join(.2)
        assert not reader.is_alive(), 'owner diagnostics waited for auxiliary lock'
    assert result[0]['snapshot_contended']
    assert result[0]['current_healthy'] is False
    assert observations.snapshot(blocking=False)['current_healthy'] is True


def test_exception_metrics_trylock_is_explicitly_inconsistent():
    from realtime.split_runtime.infra import CoalescingExceptionIO
    io=CoalescingExceptionIO(lambda key,value:'CONFIRMED')
    try:
        result=[]
        with io._aggregate_lock:
            reader=Thread(target=lambda:result.append(io.metrics(blocking=False)),daemon=True)
            reader.start();reader.join(.2)
            assert not reader.is_alive()
        assert result[0]['snapshot_contended']
        assert not result[0]['metrics_consistent']
        assert io.metrics(blocking=False)['metrics_consistent']
    finally:io.close()
