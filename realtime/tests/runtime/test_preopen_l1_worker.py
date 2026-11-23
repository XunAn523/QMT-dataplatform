from dataclasses import replace
from threading import Event
import time

from realtime.maintenance.preopen_reset import ENV,POLICY
from realtime.split_runtime.infra import ProcessOwner,SessionState
from realtime.split_runtime.l1_service import L1BarWorker
from realtime.split_runtime.protocol import timestamp
from realtime.tests.runtime.test_l1_wal_minute_build import event
from tests.test_l2_session_admission import calendar


def wait_for(predicate):
    deadline=time.monotonic()+4
    while not predicate():
        assert time.monotonic()<deadline
        time.sleep(.005)


def test_preopen_waits_for_old_writer_then_clears_queues_and_reopens_today(tmp_path,monkeypatch):
    day='2026-11-02';now=[timestamp(day,8,49)]
    monkeypatch.setenv(ENV,POLICY);monkeypatch.setattr(time,'time_ns',lambda:now[0])
    owner=ProcessOwner(tmp_path/'realtime-split','l1')
    state=SessionState(owner,day)
    state.put('cached',True)
    state.enqueue('old',dict(bar=dict(symbol='600000.SH',label_ns=timestamp(day,9,30)),expires_ns=timestamp(day,15,40)-1))
    state.flush_updates();state.close()
    entered,release=Event(),Event()
    class Storage:
        class backend:
            def read_versions(self,*args):return ()
        def __init__(self):self.cleared=0
        def write(self,key,value):
            entered.set();assert release.wait(4);return 'CONFIRMED'
        def clear_preopen(self,at,*,io_joined):
            assert release.is_set() and io_joined
            self.cleared+=1
    storage=Storage();incidents=[]
    worker=L1BarWorker(dict(l1_symbols=('600000.SH',),unit_contract='qmt-l1-native-lots-cny.v1',
        auction_confirmed=False,baseline_zero_verified=False,cross_session_verified=False,calendar=calendar()),
        owner,storage,lambda *args:incidents.append(args),clean_session=lambda **kwargs:False,offer_exception=lambda *args:True)
    try:
        raw=replace(event(now[0],offset_ms=0,seq=1,price=10,volume=0,amount=0),received_at_utc_ns=now[0])
        assert worker.offer(raw,now[0]);assert entered.wait(2)
        worker.outgoing.offer(('bars',{},('old',0,'1m')),size=128)
        now[0]=timestamp(day,8,50)
        wait_for(lambda:worker.morning.status['phase']=='STARTED')
        wait_for(lambda:worker.view()['preopen_resetting'])
        assert storage.cleared==0
        assert not worker.offer(replace(raw,received_at_utc_ns=now[0]),now[0])
        release.set()
        wait_for(lambda:worker.morning.status['phase']=='DONE')
        assert storage.cleared==1 and worker.outgoing.metrics()['items']==0
        state=SessionState(owner,day)
        assert state.get('cached') is None and not state.get('cleaned',False) and not state.pending()
        state.close()
        assert any(code=='PREOPEN_UNCONFIRMED_STATE' for code,_,_ in incidents)
        assert not worker.offer(raw,now[0])
        now[0]=timestamp(day,8,51)
        fresh=replace(event(now[0],offset_ms=0,seq=1,price=10,volume=0,amount=0),received_at_utc_ns=now[0],
            metadata={'received_at_mono_ns':time.monotonic_ns()})
        assert worker.offer(fresh,now[0])
        wait_for(lambda:worker.view().get('ready'))
        assert not worker.view()['cleaned'] and storage.cleared==1 and not worker.view()['failed']
    finally:
        release.set();worker.close();owner.close()
