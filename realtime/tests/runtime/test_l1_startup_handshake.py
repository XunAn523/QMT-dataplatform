"""Data may reach the L1 socket before its first verified control heartbeat."""
from dataclasses import replace
from threading import Event,Thread
from uuid import uuid4
import json,time
from types import SimpleNamespace
import pytest


def gate_fixture(**limits):
    from realtime.runtime.source_epoch_fence import SourceEpochFence
    from realtime.split_runtime.l1_startup_handshake import L1StartupHandshake
    clock=SimpleNamespace(now=1)
    controls=SimpleNamespace(messages_total=0,invalidations=0,manifest_verified=False)
    fence=SourceEpochFence(symbols=('600000.SH',),timeout_ns=3_000_000_000)
    forwarded=[];rejected=[]
    gate=L1StartupHandshake(fence,controls,clock=lambda:clock.now,
        forward=lambda message,fact,wall:forwarded.append((fact.source_sequence,wall)),
        reject=lambda message,fact,wall,reason,wait:rejected.append((fact.source_sequence,reason,wait)),**limits)
    def fact(seq,session='s1',generation=1):
        return SimpleNamespace(source_session_id=session,source_generation=generation,source_sequence=seq)
    def heartbeat(session='s1',generation=1):
        controls.messages_total+=1;controls.manifest_verified=True
        fence.heartbeat(session_id=session,generation=generation,sequence=controls.messages_total,now_ns=clock.now)
    return gate,clock,controls,fence,forwarded,rejected,fact,heartbeat


def test_all_eight_startup_records_release_once_with_original_receive_times():
    gate,c,ctl,fence,forwarded,rejected,fact,heartbeat=gate_fixture()
    for seq in range(1,9):assert gate.receive(seq,fact(seq),100+seq,size=64)
    assert not forwarded and not rejected and gate.metrics()['pending_items']==8
    c.now+=2_100_000_000;heartbeat();gate.pump();gate.pump()
    assert forwarded==[(seq,100+seq) for seq in range(1,9)] and not rejected
    m=gate.metrics();assert m['released_total']==8 and m['pending_bytes']==0 and m['initial_control_verified']


def test_control_first_never_buffers_or_delays_a_live_record():
    gate,c,ctl,fence,forwarded,rejected,fact,heartbeat=gate_fixture()
    heartbeat();gate.pump();assert not gate.buffering
    assert gate.receive(1,fact(1),100,size=64)
    assert forwarded==[(1,100)] and not rejected and gate.metrics()['buffered_total']==0


def test_first_control_never_authorizes_buffered_old_epoch():
    gate,c,ctl,fence,forwarded,rejected,fact,heartbeat=gate_fixture()
    gate.receive(1,fact(1,'old',1),100,size=64)
    gate.receive(2,fact(2,'new',2),101,size=64)
    heartbeat('new',2);gate.pump()
    assert forwarded==[(2,101)] and rejected[0][:2]==(1,'SOURCE_EPOCH_NOT_CURRENT')
    assert gate.metrics()['startup_dropped_total']==1


@pytest.mark.parametrize('failure',['disconnect','timeout','epoch_change'])
def test_runtime_failure_cannot_reopen_bootstrap_grace(failure):
    gate,c,ctl,fence,forwarded,rejected,fact,heartbeat=gate_fixture()
    heartbeat();gate.pump()
    if failure=='disconnect':
        ctl.invalidations+=1;ctl.manifest_verified=False;fence.disconnected(now_ns=c.now)
    elif failure=='timeout':c.now+=3_000_000_001
    else:heartbeat('new',2)
    assert not gate.receive(1,fact(1),100,size=64)
    assert not forwarded and gate.metrics()['pending_items']==0
    assert gate.metrics()['runtime_rejected_total']==1


def test_first_record_sets_fixed_deadline_and_exact_deadline_rejects_late_heartbeat():
    gate,c,ctl,fence,forwarded,rejected,fact,heartbeat=gate_fixture()
    gate.receive(1,fact(1),100,size=64)
    c.now+=2_000_000_000;gate.receive(2,fact(2),101,size=64)
    c.now=3_000_000_001;heartbeat();gate.pump()
    assert not forwarded and [r[0] for r in rejected]==[1,2]
    assert all(r[1]=='HANDSHAKE_TIMEOUT' for r in rejected)
    assert gate.metrics()['timeout_total']==1 and not gate.buffering
    # Real loss remains counted; a late valid control may only authorize NEW input.
    gate.receive(3,fact(3),102,size=64)
    assert forwarded==[(3,102)] and gate.metrics()['startup_dropped_total']==2


@pytest.mark.parametrize('limits,size',[(dict(max_items=2),64),(dict(max_bytes=128),64)])
def test_count_or_bytes_overflow_accounts_every_unreleased_record(limits,size):
    gate,c,ctl,fence,forwarded,rejected,fact,heartbeat=gate_fixture(**limits)
    gate.receive(1,fact(1),100,size=size);gate.receive(2,fact(2),101,size=size)
    assert not gate.receive(3,fact(3),102,size=size)
    assert not forwarded and [r[0] for r in rejected]==[1,2,3]
    assert all(r[1]=='HANDSHAKE_OVERFLOW' for r in rejected)
    assert gate.metrics()['pending_bytes']==0 and gate.metrics()['overflow_total']==1


def test_unverified_or_invalidated_control_discards_pending_instead_of_releasing():
    gate,c,ctl,fence,forwarded,rejected,fact,heartbeat=gate_fixture()
    gate.receive(1,fact(1),100,size=64)
    ctl.messages_total=1;ctl.invalidations=1;gate.pump()
    assert not forwarded and rejected[0][1]=='HANDSHAKE_CONTROL_INVALIDATED'


def test_drain_budget_and_new_input_preserve_receive_order():
    gate,c,ctl,fence,forwarded,rejected,fact,heartbeat=gate_fixture()
    for seq in range(1,41):gate.receive(seq,fact(seq),100+seq,size=64)
    heartbeat();gate.pump();assert len(forwarded)==16
    gate.receive(41,fact(41),141,size=64)
    gate.pump();gate.pump()
    assert [a for a,b in forwarded]==list(range(1,42)) and not rejected


def test_stop_accounts_pending_once_and_does_not_release_unverified_inputs():
    gate,c,ctl,fence,forwarded,rejected,fact,heartbeat=gate_fixture()
    gate.receive(1,fact(1),100,size=64);gate.close();gate.close()
    assert not forwarded and rejected==[(1,'HANDSHAKE_STOPPED',0)]
    with pytest.raises(RuntimeError,match='closed'):gate.receive(2,fact(2),101,size=64)


@pytest.mark.parametrize('close_before_control',[False,True])
def test_real_zmq_data_before_first_control_reaches_bar_worker_once_in_order(tmp_path,monkeypatch,close_before_control):
    from realtime.runtime.live_stages import QmtSourceLivePublisher
    from realtime.runtime.shared_source_control import SharedSourceControlPublisher
    from realtime.runtime.zmq_live_bus import ZmqLivePublisher,ZmqLiveSubscriber
    from realtime.split_runtime import service
    from realtime.split_runtime.l1 import L1Lane
    from realtime.split_runtime.protocol import timestamp
    from realtime.tests.runtime.test_l1_wal_minute_build import event
    from tests.test_l2_session_admission import calendar
    now=timestamp('2026-11-06',15,0,2) if close_before_control else timestamp('2026-11-06',13,18,16)
    wall=[now]
    monkeypatch.setattr(service.time,'time_ns',lambda:wall[0])
    class Storage:
        backend=object()
        def __init__(self,*args):pass
        def write(self,key,value):return 'CONFIRMED'
    monkeypatch.setattr(service,'backend',lambda config:object())
    monkeypatch.setattr(service,'RealtimeStorage',Storage)
    entered=Event();accepted=[];original=L1Lane.ingest
    def observed(self,raw,now_ns,**kwargs):
        accepted.append(raw.source_sequence)
        if len(accepted)==3:entered.set()
        return original(self,raw,now_ns,**kwargs)
    monkeypatch.setattr(L1Lane,'ingest',observed)
    token=uuid4().hex
    config=dict(root=str(tmp_path/'realtime-split'),raw_endpoint='inproc://startup-raw-'+token,
        control_endpoint='inproc://startup-control-'+token,l1_output='inproc://startup-out-'+token,
        l1_symbols=('600000.SH',),calendar=calendar(),manifest_sha256='a'*64,
        unit_contract='UNVERIFIED',auction_confirmed=False,baseline_zero_verified=False,
        cross_session_verified=False,source_manifest_sha256='f'*64)
    fact=event(timestamp('2026-11-06',14,59) if close_before_control else timestamp('2026-11-06',13,18),
        offset_ms=59000 if close_before_control else 16000,seq=1,price=10,volume=100,amount=1000)
    fact=replace(fact,received_at_utc_ns=now,metadata={**fact.metadata,'subscription_config_hash':'f'*64})
    stop=Event();errors=[]
    def run():
        try:service.run_lane(config,'l1',stop)
        except BaseException as error:errors.append(error)
    with ZmqLivePublisher(config['raw_endpoint'],high_watermark=128,observe_subscriptions=True) as raw, \
         ZmqLivePublisher(config['control_endpoint'],high_watermark=64,observe_subscriptions=True,producer_replica_id='qmt-source-control') as control, \
         ZmqLiveSubscriber((config['l1_output'],),topics=('split.l1',),high_watermark=128) as output:
        thread=Thread(target=run);thread.start()
        try:
            raw.wait_for_test_subscription('raw.qmt.s0.l1_tick')
            control.wait_for_test_subscription('control.qmt.source.v1')
            publisher=QmtSourceLivePublisher(raw)
            owner=SharedSourceControlPublisher(control,session_id=fact.source_session_id,
                generation=fact.source_generation,subscription_manifest_sha256='f'*64)
            for seq in (1,2,3):publisher.publish(replace(fact,source_sequence=seq,feed_sequence=seq))
            end=time.monotonic()+2
            while True:
                assert time.monotonic()<end and not errors,errors
                records=output.poll(max_messages=32,timeout_ms=20)
                path=tmp_path/'realtime-split/status-l1.json'
                if path.exists() and json.loads(path.read_text()).get('stats',{}).get('input_frames_total',0)>=3:break
            assert not accepted,'unverified input must not reach Bar fitting'
            if close_before_control:wall[0]=timestamp('2026-11-06',15,0,4)
            end=time.monotonic()+2
            while True:
                assert time.monotonic()<end and not errors,errors
                owner.heartbeat();output.poll(max_messages=32,timeout_ms=20)
                status=json.loads(path.read_text())
                if entered.is_set() and status.get('bar_worker',{}).get('accepted_serial')==3:break
            if close_before_control:
                assert accepted==[1,2,3] and status['bar_worker']['accepted_serial']==3
                assert status['startup_handshake']['released_total']==3
                assert status['stats']['source_rejected_total']==0
            else:
                assert accepted==[1,2,3]
                end=time.monotonic()+2
                while True:
                    assert time.monotonic()<end
                    owner.heartbeat();output.poll(max_messages=32,timeout_ms=20)
                    status=json.loads(path.read_text())
                    if status['ready']:break
                assert status['stats']['source_rejected_total']==0
        finally:
            stop.set();thread.join(10)
        assert not thread.is_alive() and not errors,errors
