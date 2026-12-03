from collections import Counter,deque
from threading import Event,Lock
from types import SimpleNamespace
import time
import pytest
from realtime.standalone.runtime import Standalone
from realtime.standalone.diagnostics import drain_state,failure_state,thread_locations


def view():return dict(accepted_serial=1,processed_serial=1,sampled_mono_ns=time.monotonic_ns(),pending_minutes={'items':0})

@pytest.mark.parametrize('field,value,reason',[
    ('processed_serial',0,'L1_INPUT_PENDING'),('sampled_mono_ns',0,'L1_VIEW_NOT_REFRESHED'),
    ('pending_minutes',{'items':1},'L1_PERSISTENCE_PENDING')])
def test_drain_explains_each_l1_blocker(field,value,reason):
    starting=time.monotonic_ns();state=view();state[field]=value
    result=drain_state(state,{'items':0},{'items':0},2,2,starting,time.monotonic_ns(),12,True)
    assert result['blocked']==[reason]


def test_drain_explains_queues_and_preserves_nondurable_semantics():
    state=view();state['pending_minutes']={'items':4}
    result=drain_state(state,{'items':1},{'items':2},3,2,0,time.monotonic_ns(),12,False)
    assert result['blocked']==['L2_INPUT_PENDING','L2_QUEUE_PENDING','L1_PUBLICATION_PENDING']


def fake_runtime():
    runtime=Standalone.__new__(Standalone)
    runtime.lock=Lock();runtime.source_lock=Lock();runtime.stats=Counter(l2_processed=0,l2_accepted=0)
    runtime.incidents=deque(maxlen=64);runtime.last_drain=None;runtime.failure_diagnostics=deque(maxlen=16)
    runtime.first_failure_diagnostic=None
    runtime.failure=None;runtime.source_gate=None;runtime.stop=Event();runtime.archive_writer=None
    runtime.pool=SimpleNamespace(clean=lambda **kw:None)
    runtime.l1=SimpleNamespace(view=view,outgoing=SimpleNamespace(metrics=lambda:{'items':0}))
    runtime.l2_queue=SimpleNamespace(metrics=lambda:{'items':0})
    return runtime


def test_real_barrier_timeout_captures_pending_work():
    runtime=fake_runtime();runtime.stats['l2_accepted']=1
    with pytest.raises(RuntimeError,match='source drain deadline'):
        runtime._day_barrier(seconds=.03)
    assert runtime.last_drain['blocked']==['L2_INPUT_PENDING']
    assert runtime.stats['REPLAY_DRAIN_DEADLINE']==1
    assert runtime.last_drain['deadline_seconds']==.03


def test_first_failure_survives_shutdown_errors_and_diagnostics_are_bounded():
    runtime=fake_runtime()
    def fail():raise ValueError('credential-like-payload-must-not-be-recorded')
    first=runtime._thread('source',fail);first.join(2)
    for _ in range(18):runtime._thread('archive',fail).join(2)
    assert runtime.failure=='source:ValueError'
    assert runtime.first_failure_diagnostic['stage']=='source'
    assert runtime.stop.is_set() and len(runtime.failure_diagnostics)==16
    assert 'credential-like' not in repr(runtime.failure_diagnostics)
    assert runtime.failure_diagnostics[-1]['stack'][-1]['function']=='fail'


def test_ready_barrier_returns_and_cancel_does_not_claim_timeout():
    runtime=fake_runtime();runtime._day_barrier(seconds=.1)
    assert runtime.last_drain['blocked']==[]
    runtime.stop.set();runtime._day_barrier(seconds=.01)
    assert runtime.stats['REPLAY_DRAIN_DEADLINE']==0


def test_thread_snapshot_locates_blocking_operation_without_local_values():
    from threading import Thread
    entered=Event();release=Event()
    def slow_storage():
        secret='must-not-export-stack-locals'
        entered.set();release.wait(5)
    worker=Thread(target=slow_storage);worker.start()
    try:
        assert entered.wait(1)
        captured=thread_locations({'l1':worker})
        assert captured['l1']['alive']
        assert 'slow_storage' in [frame['function'] for frame in captured['l1']['stack']]
        assert 'must-not-export' not in repr(captured)
    finally:release.set();worker.join(2)
