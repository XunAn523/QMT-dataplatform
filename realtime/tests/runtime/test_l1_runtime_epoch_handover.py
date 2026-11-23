"""Authenticated runtime handover does not grant authority to raw input."""
from types import SimpleNamespace
import pytest
from realtime.tests.runtime.test_l1_startup_handshake import gate_fixture


def runtime_gate(**limits):
    g,c,ctl,f,out,rejected,fact,hb=gate_fixture(**limits)
    g.expected_manifest_sha256='f'*64
    hb();g.pump()
    ctl.invalidations+=1;ctl.manifest_verified=False;f.disconnected(now_ns=c.now)
    def new(seq,generation=2,manifest='f'*64):
        v=fact(seq,'new'+str(generation),generation)
        v.metadata={'subscription_config_hash':manifest}
        return v
    return g,c,ctl,f,out,rejected,new,hb


def test_seventeen_new_epoch_inputs_wait_then_release_once():
    g,c,ctl,f,out,rejected,new,hb=runtime_gate()
    for n in range(1,18):assert g.receive(n,new(n),100+n,size=64)
    assert not out and not rejected
    hb('new2',2);g.pump();g.pump()
    assert out==[(n,100+n) for n in range(1,18)] and not rejected
    assert g.metrics()['handover_started_total']==1


@pytest.mark.parametrize('case',['old','manifest','control_failed','competing'])
def test_runtime_unsafe_candidate_is_never_forwarded(case):
    g,c,ctl,f,out,rejected,new,hb=runtime_gate()
    if case=='control_failed':ctl._failed=True
    candidate=new(1,generation=1 if case=='old' else 2,manifest='0'*64 if case=='manifest' else 'f'*64)
    g.receive(1,candidate,100,size=64)
    if case=='competing':
        g.receive(2,new(2,generation=3),101,size=64)
        hb('new3',3);g.pump()
    assert not out
    if case!='competing':assert len(rejected)==1 and not g.metrics()['pending_items']


def test_runtime_timeout_fixed_and_does_not_reopen_same_candidate():
    g,c,ctl,f,out,rejected,new,hb=runtime_gate()
    g.receive(1,new(1),100,size=64)
    c.now+=2_000_000_000;g.receive(2,new(2),101,size=64)
    c.now+=1_000_000_000;g.pump()
    g.receive(3,new(3),102,size=64)
    assert not out and len(rejected)==3 and not g.metrics()['pending_items']


def test_second_verified_epoch_can_handover_again_without_clearing_counters():
    g,c,ctl,f,out,rejected,new,hb=runtime_gate()
    g.receive(1,new(1),100,size=64);hb('new2',2);g.pump()
    ctl.invalidations+=1;ctl.manifest_verified=False;f.disconnected(now_ns=c.now)
    g.receive(2,new(2,generation=3),101,size=64);hb('new3',3);g.pump()
    assert out==[(1,100),(2,101)] and not rejected
    assert g.metrics()['handover_started_total']==2


def test_runtime_oversized_first_record_cannot_use_small_supplied_size():
    g,c,ctl,f,out,rejected,new,hb=runtime_gate(max_bytes=128)
    v=new(1);v.raw_payload=b'x'*1024
    assert not g.receive(1,v,100,size=64)
    assert not out and g.metrics()['pending_bytes']==0


@pytest.mark.parametrize('limits', [dict(max_items=2),dict(max_bytes=128)])
def test_runtime_overflow_expires_entire_candidate_without_retry(limits):
    g,c,ctl,f,out,rejected,new,hb=runtime_gate(**limits)
    for n in range(1,5):g.receive(n,new(n),100+n,size=64)
    assert not out and len(rejected)==4 and not g.metrics()['pending_items']
    assert g.metrics()['overflow_total']==1


def test_live_old_epoch_does_not_grant_raw_candidate_waiting_permission():
    g,c,ctl,f,out,rejected,new,hb=runtime_gate()
    hb();g.pump()
    assert not g.receive(1,new(1),100,size=64)
    assert not out and len(rejected)==1 and not g.metrics()['pending_items']


def test_bad_heartbeat_and_expired_grace_do_not_authorize_saved_records():
    g,c,ctl,f,out,rejected,new,hb=runtime_gate()
    assert g.receive(1,new(1),100,size=64)
    c.now+=3_000_000_000;hb('new2',2);g.pump()
    assert not out and rejected[0][1]=='HANDSHAKE_TIMEOUT'
    assert g.receive(2,new(2),101,size=64)
    assert out==[(2,101)]


def test_real_local_zmq_control_and_data_support_two_authenticated_handovers():
    from uuid import uuid4
    from dataclasses import replace
    import time
    from realtime.runtime.live_stages import QmtSourceLivePublisher,_decode_raw_live_message
    from realtime.runtime.zmq_live_bus import ZmqLivePublisher,ZmqLiveSubscriber
    from realtime.runtime.shared_source_control import SharedSourceControlPublisher,SharedSourceControlConsumer,TOPIC
    from realtime.runtime.source_epoch_fence import SourceEpochFence
    from realtime.split_runtime.l1_startup_handshake import L1StartupHandshake
    from realtime.tests.runtime.test_l1_wal_minute_build import event
    from realtime.split_runtime.protocol import timestamp
    token=uuid4().hex;data='inproc://handover-data-'+token;control='inproc://handover-control-'+token
    with ZmqLivePublisher(data,high_watermark=128,observe_subscriptions=True) as producer, \
         ZmqLivePublisher(control,high_watermark=128,observe_subscriptions=True,producer_replica_id='qmt-source-control') as ctlpub, \
         ZmqLiveSubscriber((data,),high_watermark=128,topics=('raw.qmt.s0.l1_tick',)) as raw, \
         ZmqLiveSubscriber((control,),high_watermark=128,topics=(TOPIC,)) as ctlsub:
        producer.wait_for_test_subscription('raw.qmt.s0.l1_tick');ctlpub.wait_for_test_subscription(TOPIC)
        fence=SourceEpochFence(symbols=('600000.SH',),timeout_ns=3_000_000_000)
        controls=SharedSourceControlConsumer(ctlsub,fence=fence,expected_replica='qmt-source-control',expected_manifest_sha256='f'*64)
        forwarded=[];rejected=[]
        gate=L1StartupHandshake(fence,controls,expected_manifest_sha256='f'*64,
            forward=lambda m,f,w:forwarded.append(f.source_sequence),reject=lambda *a:rejected.append(a))
        publication=QmtSourceLivePublisher(producer);sequence=0;control_sequence=0
        def pump_control():
            end=time.monotonic()+2
            while not controls.pump(now_ns=time.monotonic_ns(),max_messages=64,timeout_ms=10):assert time.monotonic()<end
            gate.pump()
        for generation in (1,2,3):
            session='session-'+str(generation)
            owner=SharedSourceControlPublisher(ctlpub,session_id=session,generation=generation,subscription_manifest_sha256='f'*64)
            # A lease can advance inside one transport boot; its topic sequence
            # remains monotone. No SDK or production endpoint is constructed.
            owner._sequence=control_sequence
            for _ in range(17):
                sequence+=1
                f=event(timestamp('2026-11-06',10),offset_ms=0,seq=sequence,price=10,volume=100,amount=1000)
                f=replace(f,source_session_id=session,source_generation=generation,metadata={'subscription_config_hash':'f'*64})
                publication.publish(f)
                messages=raw.poll(max_messages=1,timeout_ms=500);assert len(messages)==1
                gate.receive(messages[0],_decode_raw_live_message(messages[0]),time.time_ns(),size=4096)
            assert len(forwarded)==17*(generation-1)
            owner.heartbeat();pump_control();gate.pump()
            assert forwarded==list(range(1,sequence+1)) and not rejected
            owner.disconnected();pump_control();control_sequence=owner._sequence
        assert gate.metrics()['handover_started_total']==2
        gate.close()
