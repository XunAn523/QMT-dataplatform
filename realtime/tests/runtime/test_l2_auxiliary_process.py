import json
import os
import time

from realtime.split_runtime.auxiliary_io import AuxiliaryOperation
from realtime.split_runtime.infra import ProcessOwner,SessionState,AsyncLatestIO,encode


def test_status_and_diagnostics_share_an_sdk_free_process_without_book_storage(tmp_path):
    with_owner=ProcessOwner(tmp_path/'realtime-split','l2')
    state=SessionState(with_owner,'2026-11-17')
    config=dict(root=str(with_owner.root))
    operation=AuxiliaryOperation('status',config)
    try:
        assert operation.metrics()['pid']!=os.getpid()
        assert operation('__hotpath_tail__',encode(dict(sample_index=2)))=='CONFIRMED'
        assert state.get('book:600900.SH') is None
        assert operation('status',encode(dict(pid=os.getpid(),ready=False)))=='CONFIRMED'
        assert json.loads((with_owner.root/'status-l2.json').read_bytes())['pid']==os.getpid()
        operation.process.terminate();operation.process.wait(timeout=5)
        assert operation('status',b'{}')=='UNCERTAIN'
    finally:
        operation.close();state.close();with_owner.close()
    assert not operation.reader.is_alive()


def test_encoded_io_preserves_latest_bytes_and_drains_without_parent_decode(monkeypatch):
    seen=[]
    worker=AsyncLatestIO(lambda key,body:seen.append((key,body)) or 'CONFIRMED',encoded_operation=True)
    worker.offer_encoded('book',b'{"version":1}')
    worker.close()
    assert seen==[('book',b'{"version":1}')]


def test_ten_session_rotations_drain_status_and_release_old_objects(tmp_path):
    from datetime import date,timedelta
    import gc,weakref
    owner=ProcessOwner(tmp_path/'realtime-split','l2')
    refs=[]
    try:
        for n in range(10):
            day=(date(2026,11,17)+timedelta(days=n)).isoformat()
            state=SessionState(owner,day)
            operation=AuxiliaryOperation('status',dict(root=str(owner.root)))
            worker=AsyncLatestIO(operation,encoded_operation=True,max_items=2,max_bytes=1024,finalizer=operation.close)
            for sequence in range(32):
                assert worker.offer_encoded('status',encode(dict(sample_index=sequence)))
            worker.close()
            assert state.get('book:600900.SH') is None
            assert json.loads((owner.root/'status-l2.json').read_bytes())==dict(sample_index=31)
            assert operation.process.poll()==0 and not operation.reader.is_alive()
            state.close();refs.append(weakref.ref(operation))
            del operation,worker,state
            gc.collect()  # Offline lifecycle test only; never a runtime GC policy.
            assert all(ref() is None for ref in refs)
    finally:owner.close()
