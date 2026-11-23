"""Closing decisions must not depend on hitting an exact wall-clock nanosecond."""
from contextlib import contextmanager
from dataclasses import replace
import pytest

from realtime.split_runtime.infra import ProcessOwner, SessionState
from realtime.split_runtime.l1 import L1Lane, pack_fact
from realtime.split_runtime.protocol import timestamp, labels
from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
from realtime.tests.runtime.test_l1_wal_minute_build import event
from realtime.tests.runtime.test_l1_minute_wal import open_wal, LossSink
from realtime.tests.runtime.l1_source_fixtures import source_tick

DAY = '2026-11-04'
END = timestamp(DAY, 15)
DEADLINE = END + 3_000_000_000


class IO:
    def __init__(self): self.offered = []
    def results(self): return ()
    def offer(self, key, value): self.offered.append((key, value)); return True


@contextmanager
def lane(tmp_path):
    previous = event(END, offset_ms=-61_000, seq=1, price=10, volume=100, amount=1000)
    raw = event(END, offset_ms=-1000, seq=2, price=11, volume=101, amount=1011)
    owner = ProcessOwner(tmp_path/'realtime-split', 'l1')
    state = SessionState(owner, DAY)
    state.put('next:'+raw.symbol, labels(DAY).index(END))
    state.put('baseline:'+raw.symbol, pack_fact(project_l1_snapshot(previous).fact))
    wal = open_wal(tmp_path/'l1-minute-wal-test', raw, LossSink())
    sent, incidents, io = [], [], IO()
    engine = L1Lane(day=DAY, symbols=(raw.symbol,), state=state, wal=wal, history=None,
        io=io, emit=lambda stream, payload: sent.append((stream, payload)) or True,
        incident=lambda *args: incidents.append(args), now_ns=END-60_000_000_000,
        unit_contract='qmt-l1-native-lots-cny.v1')
    try: yield engine, state, raw, sent, incidents, io
    finally: wal.close(); state.close(); owner.close()


@pytest.mark.parametrize('jitter', [1, 10_000_000, 50_000_000])
def test_crossing_deadline_finalizes_last_minute_once(tmp_path, jitter):
    with lane(tmp_path) as (engine, state, raw, sent, incidents, io):
        engine.ingest(raw, END-500_000_000)
        engine.tick(DEADLINE-jitter)
        assert not [v for s,v in sent if s=='bars']
        source_tick(engine,DEADLINE+jitter)
        engine.tick(DEADLINE+jitter+1)
        bars=[v for s,v in sent if s=='bars']
        assert len(bars)==1 and bars[0]['label_ns']==END
        assert bars[0]['close']==11
        assert state.get('l1_close')['phase']=='DRAINED'


def test_ordered_fence_can_hold_decision_until_accepted_input_drains(tmp_path):
    with lane(tmp_path) as (engine, state, raw, sent, incidents, io):
        engine.ingest(raw, END-500_000_000)
        source_tick(engine,DEADLINE+1,close_ready=False)
        assert not [v for s,v in sent if s=='bars']
        closing=event(END,offset_ms=0,seq=3,price=12,volume=103,amount=1035)
        engine.ingest(closing,DEADLINE+10_000_000,admitted_at_ns=DEADLINE-1)
        engine.tick(DEADLINE+20_000_000,close_ready=True)
        bars=[v for s,v in sent if s=='bars']
        assert len(bars)==1 and bars[0]['close']==12


def test_after_cutoff_new_input_does_not_change_final_bar(tmp_path):
    with lane(tmp_path) as (engine, state, raw, sent, incidents, io):
        engine.ingest(raw,END-500_000_000)
        source_tick(engine,DEADLINE+1)
        late=event(END,offset_ms=0,seq=3,price=99,volume=999,amount=9999)
        engine.ingest(late,DEADLINE+1,admitted_at_ns=DEADLINE+1)
        engine.tick(DEADLINE+2)
        bars=[v for s,v in sent if s=='bars']
        assert len(bars)==1 and bars[0]['close']==11


def test_retry_persistence_after_close_without_republishing(tmp_path):
    with lane(tmp_path) as (engine, state, raw, sent, incidents, io):
        engine.ingest(raw,END-500_000_000)
        source_tick(engine,DEADLINE+1)
        assert io.offered and state.pending()
        assert io.offered[0][1]['expires_ns']==timestamp(DAY,15,40)-1
        engine.tick(timestamp(DAY,15,1),decide=False)
        assert engine.persistence_healthy
        assert len([v for s,v in sent if s=='bars'])==1


def test_wall_drain_deadline_cannot_expire_source_owned_final_minute(tmp_path):
    with lane(tmp_path) as (engine, state, raw, sent, incidents, io):
        engine.ingest(raw,END-500_000_000)
        engine.tick(END+10_000_000_001)
        assert not [v for s,v in sent if s=='bars']
        assert not any(row[0]=='L1_CLOSE_DRAIN_EXPIRED' for row in incidents)
        assert engine.persistence_healthy
        source_tick(engine,END+10_000_000_001)
        assert len([v for s,v in sent if s=='bars'])==1


def test_existing_decision_survives_a_new_lane_without_duplicate_send(tmp_path):
    with lane(tmp_path) as (engine, state, raw, sent, incidents, io):
        engine.ingest(raw,END-500_000_000)
        source_tick(engine,DEADLINE+1)
        assert len([v for s,v in sent if s=='bars'])==1
        again=L1Lane(day=DAY,symbols=(raw.symbol,),wal=engine.wal,state=state,history=None,io=io,
            emit=lambda *args: pytest.fail('duplicate after restart'),incident=lambda *args:None,
            now_ns=DEADLINE+2)
        again.tick(DEADLINE+3)


def test_real_worker_fence_drains_preaccepted_fifo_without_a_control_queue_slot(tmp_path,monkeypatch):
    from threading import Event
    import time
    from realtime.split_runtime import l1_service
    from tests.test_l2_session_admission import calendar
    clock=[END-500_000_000]
    monkeypatch.setattr(l1_service.time,'time_ns',lambda:clock[0])
    entered,release=Event(),Event()
    original=l1_service.SessionState
    def blocked(*args,**kwargs):
        entered.set();assert release.wait(3)
        return original(*args,**kwargs)
    monkeypatch.setattr(l1_service,'SessionState',blocked)
    class Backend:
        def read_versions(self,*a,**k):return []
    class Storage:
        backend=Backend()
        def write(self,*a):return 'CONFIRMED'
    owner=ProcessOwner(tmp_path/'realtime-split','l1')
    config=dict(l1_symbols=('600000.SH',),calendar=calendar(),unit_contract='UNVERIFIED',
        auction_confirmed=False,baseline_zero_verified=False,cross_session_verified=False)
    worker=l1_service.L1BarWorker(config,owner,Storage(),lambda *a:None,
        clean_session=lambda **k:False,offer_exception=lambda *a:True)
    try:
        raw=event(END,offset_ms=-1000,seq=1,price=11,volume=1,amount=11)
        closing=event(END,offset_ms=0,seq=2,price=12,volume=2,amount=23)
        assert worker.offer(raw,END-500_000_000)
        assert entered.wait(1)
        assert worker.offer(closing,DEADLINE-1)
        clock[0]=DEADLINE+10_000_000
        assert worker.seal_admission() is None
        progress=event(END,offset_ms=3000,seq=3,price=12,volume=2,amount=23)
        assert worker.offer(progress,clock[0])
        assert worker.seal_admission()==3
        assert not worker.closing_ready(DAY)
        release.set()
        until=time.monotonic()+3
        outgoing=None
        while outgoing is None and time.monotonic()<until:
            outgoing=worker.outgoing.take(timeout=.05)
        assert outgoing is not None and outgoing[1]['close']==12
        worker.publication_attempted(outgoing[2])
        late=event(END,offset_ms=0,seq=4,price=99,volume=3,amount=122)
        assert worker.offer(late,clock[0])
        until=time.monotonic()+3
        while worker.view()['processed_serial']<4:
            assert time.monotonic()<until;time.sleep(.005)
        assert worker.closing_ready(DAY) and worker.view()['processed_serial']==4
        assert worker.view()['after_close_inputs']==1 and not worker.view()['failed']
    finally:
        release.set();worker.close();owner.close()
