"""Real local worker thread binds source day and source fences before wall time."""
import time
from realtime.split_runtime.infra import ProcessOwner
from realtime.split_runtime.l1_service import L1BarWorker
from realtime.split_runtime.protocol import NS, timestamp
from realtime.tests.runtime.test_l1_wal_minute_build import event
from tests.test_l2_session_admission import calendar


def wait_for(predicate):
    end=time.monotonic()+5
    while not predicate():
        assert time.monotonic()<end
        time.sleep(.01)


def test_waiting_worker_does_not_open_wall_day_and_source_fence_is_data_driven(tmp_path):
    class Storage:
        class backend:
            @staticmethod
            def read_versions(*args,**kwargs):return ()
        def write(self,key,value):return 'CONFIRMED'
    root=tmp_path/'realtime-split';owner=ProcessOwner(root,'l1')
    source=timestamp('2026-11-02',14,59)
    raw=event(source,offset_ms=1000,seq=1,price=10,volume=1,amount=10)
    config=dict(l1_symbols=(raw.symbol,),unit_contract='UNVERIFIED',calendar=calendar(),
        auction_confirmed=False,baseline_zero_verified=False,cross_session_verified=False)
    incidents=[]
    worker=L1BarWorker(config,owner,Storage(),lambda *x:incidents.append(x),
        clean_session=lambda **x:False,offer_exception=lambda *x:True)
    try:
        wait_for(lambda:bool(worker.view().get('sampled_mono_ns')))
        assert worker.view()['day'] is None and not list(root.glob('20*'))
        assert worker.seal_admission() is None
        assert worker.offer(raw,timestamp('2026-11-20',16))
        wait_for(lambda:worker.view()['processed_serial']==1)
        wait_for(lambda:worker.view().get('day')=='2026-11-02')
        view=worker.view()
        assert not view['failed'] and view['source_timeline']['max_source_time_ns']==source+NS
        assert view['close_fence'] is None
        assert (root/'2026-11-02').is_dir() and not (root/'2026-11-20').exists()
        close=event(timestamp('2026-11-02',15),offset_ms=3000,seq=2,price=10,volume=1,amount=10)
        assert worker.offer(close,timestamp('2026-11-01',8))
        wait_for(lambda:worker.view()['processed_serial']==2)
        assert worker.view()['close_fence']==2
    finally:
        worker.close();owner.close()
