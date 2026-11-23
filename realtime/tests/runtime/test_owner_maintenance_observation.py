from realtime.split_runtime.blocking_observation import ActivityRecorder

def test_lock_wait_and_hold_are_separate_from_outer_maintenance():
    now=[0]
    activity=ActivityRecorder(clock=lambda:now[0],cpu=lambda:0)
    class Lock:
        def acquire(self,blocking=True):now[0]+=2_000_000;return True
        def release(self):pass
    with activity.measure('status_results'):
        with activity.locked(Lock()):now[0]+=100
    metrics=activity.metrics()
    assert metrics['stages']['io_lock_wait']['max_ns']==2_000_000
    assert metrics['stages']['io_lock_hold']['max_ns']==100
    assert metrics['stages']['status_results']['max_ns']==2_000_100

def test_failed_operation_keeps_original_interval():
    now=[0];activity=ActivityRecorder(clock=lambda:now[0],cpu=lambda:0)
    try:
        with activity.measure('status_pack'):
            now[0]+=3_000_000
            raise RuntimeError('offline-only fault')
    except RuntimeError:pass
    assert activity.metrics()['stages']['status_pack']['max_ns']==3_000_000
