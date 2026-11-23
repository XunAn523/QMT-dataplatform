import time
from realtime.split_runtime.infra import AsyncLatestIO


def test_io_failure_retains_stage_identity_without_leaking_exception_text():
    from realtime.split_runtime.io_evidence import FailureObservations,stage_call
    evidence=FailureObservations()
    def operation(key,value):
        return stage_call('local_aggregate',lambda:(_ for _ in ()).throw(OSError(5,'password=secret')))
    io=AsyncLatestIO(operation,failure_observer=evidence)
    assert io.offer('exception:one',{'sequence':1})
    io.close()
    sample=evidence.snapshot()
    assert sample['failure_attempts_total']==sample['unresolved_versions']==1
    assert sample['last_failure']['stage']=='local_aggregate'
    assert sample['last_failure']['error_type']=='OSError' and sample['last_failure']['errno']==5
    assert len(sample['last_failure']['body_sha256'])==64
    assert sample['last_failure']['pid']==__import__('os').getpid()
    assert len(sample['last_failure']['io_instance_id'])==32 and 'boot_id' in sample['last_failure']
    assert 'secret' not in str(sample) and 'password' not in str(sample)


def test_exact_ack_recovers_current_state_but_keeps_failure_history():
    from realtime.split_runtime.io_evidence import FailureObservations
    evidence=FailureObservations();evidence.observe('key',b'{"v":1}','UNCERTAIN')
    evidence.observe('key',b'{"v":2}','CONFIRMED')
    assert evidence.snapshot()['unresolved_versions']==1
    evidence.observe('key',b'{"v":1}','CONFIRMED')
    sample=evidence.snapshot()
    assert sample['current_healthy'] and sample['recovered_versions_total']==1
    assert sample['failure_attempts_total']==1 and sample['first_failure']


def test_clickhouse_insert_and_readback_failures_have_different_safe_stages(tmp_path):
    import pytest
    from realtime.split_runtime.infra import ProcessOwner
    from realtime.split_runtime.storage import RealtimeStorage,ExceptionLog
    from realtime.split_runtime.io_evidence import IOStageError
    class Backend:
        _database='realtime';fail_at=1
        def read_hashes(self,*args):return ()
        def insert_minute(self,*args):return True
        def _query(self,*args):
            self.calls+=1
            if self.calls==self.fail_at:raise TimeoutError('token=never-copy-me')
            return ''
    owner=ProcessOwner(tmp_path/'realtime-split','l1');log=ExceptionLog(owner,aggregate=True)
    try:
        row=log.record('2026-11-18','TEST')
        backend=Backend();storage=RealtimeStorage(backend,owner);storage.exception_diagnostics=True
        for stage,n in (('clickhouse_insert',1),('clickhouse_readback',2)):
            backend.calls=0;backend.fail_at=n
            with pytest.raises(IOStageError) as caught:storage.write_exception_batch('l1',[row])
            assert caught.value.stage==stage and caught.value.error_type=='TimeoutError'
            assert 'never-copy' not in str(caught.value)
    finally:log.close();owner.close()
