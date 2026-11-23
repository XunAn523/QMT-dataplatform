from dataclasses import replace
import json
from threading import Event,Thread
import time
from uuid import uuid4

from realtime.maintenance.preopen_reset import ENV,POLICY
from realtime.runtime.live_stages import QmtSourceLivePublisher
from realtime.runtime.shared_source_control import SharedSourceControlPublisher
from realtime.runtime.zmq_live_bus import ZmqLivePublisher,ZmqLiveSubscriber
from realtime.split_runtime import service
from realtime.split_runtime.infra import ProcessOwner,SessionState
from realtime.split_runtime.protocol import timestamp
from realtime.streaming.contracts import FeedKind,L2BookEvent,PriceLevel
from realtime.tests.streaming.test_l2_book import _raw
from tests.test_l2_session_admission import calendar


def test_l2_preopen_reset_reopens_today_keeps_source_socket_and_tags_new_book(tmp_path,monkeypatch):
    order=[]
    original_prepare=service.prepare_lane
    def prepare(*args,**kwargs):
        order.append('prepare')
        return original_prepare(*args,**kwargs)
    original_subscriber=service.ZmqLiveSubscriber
    def subscriber(endpoints,**kwargs):
        if kwargs['topics'][0].startswith('raw.'):order.append('raw_open')
        return original_subscriber(endpoints,**kwargs)
    monkeypatch.setattr(service,'prepare_lane',prepare)
    monkeypatch.setattr(service,'ZmqLiveSubscriber',subscriber)
    day='2026-11-02';now=[timestamp(day,8,49)]
    monkeypatch.setenv(ENV,POLICY);monkeypatch.setattr(time,'time_ns',lambda:now[0])
    class Storage:
        def __init__(self,*args):pass
        def write(self,*args):return 'CONFIRMED'
    monkeypatch.setattr(service,'backend',lambda config:object())
    monkeypatch.setattr(service,'RealtimeStorage',Storage)
    root=tmp_path/'realtime-split';owner=ProcessOwner(root,'l2');state=SessionState(owner,day)
    state.put('cached',True);state.flush_updates();state.close();owner.close()
    token=uuid4().hex
    config=dict(root=str(root),raw_endpoint='inproc://raw-'+token,control_endpoint='inproc://control-'+token,
        l2_output='inproc://out-'+token,l2_symbols=('600000.SH',),calendar=calendar(),
        manifest_sha256='a'*64,l2_units_verified=False,source_manifest_sha256='f'*64)
    stop,errors=Event(),[]
    def run():
        try:service.run_lane(config,'l2',stop)
        except BaseException:
            import traceback
            errors.append(traceback.format_exc())
            traceback.print_exc()
    def fact(sequence):
        event=L2BookEvent(event_time_ns=now[0],kind='quote',bids=(PriceLevel(10,100),),asks=(PriceLevel(11,100),))
        raw=_raw(sequence,sequence,FeedKind.L2_QUOTE,event)
        return replace(raw,received_at_utc_ns=now[0],metadata={'subscription_config_hash':'f'*64,'received_at_mono_ns':time.monotonic_ns()},
            raw_payload=json.dumps(dict(feed_kind='l2_quote',operation='snapshot',event_time_ns=now[0],
                bids=[dict(price=10,quantity=100)],asks=[dict(price=11,quantity=100)],
                vendor_payload=dict(time=now[0]//1_000_000))).encode())
    with ZmqLivePublisher(config['raw_endpoint'],high_watermark=128,observe_subscriptions=True) as pub, \
         ZmqLivePublisher(config['control_endpoint'],high_watermark=64,observe_subscriptions=True,
                          producer_replica_id='qmt-source-control') as control, \
         ZmqLiveSubscriber((config['l2_output'],),topics=('split.l2',),high_watermark=128) as output:
        initial=fact(1)
        ctl=SharedSourceControlPublisher(control,session_id=initial.source_session_id,generation=initial.source_generation,
            subscription_manifest_sha256='f'*64)
        thread=Thread(target=run);thread.start()
        try:
            pub.wait_for_test_subscription('raw.qmt.s0.l2_quote');control.wait_for_test_subscription('control.qmt.source.v1')
            assert order[:2]==['prepare','raw_open']
            deadline=time.monotonic()+4
            while True:
                assert time.monotonic()<deadline and not errors,errors
                ctl.heartbeat()
                if any(m.payload.get('source_available') for m in output.poll(max_messages=64,timeout_ms=30)):break
            publisher=QmtSourceLivePublisher(pub);publisher.publish(initial)
            deadline=time.monotonic()+4
            while not (root/'status-l2.json').exists():
                assert time.monotonic()<deadline and not errors,errors
                ctl.heartbeat();output.poll(max_messages=64,timeout_ms=30)
            now[0]=timestamp(day,8,50)
            deadline=time.monotonic()+5
            while True:
                assert time.monotonic()<deadline and not errors,errors
                ctl.heartbeat();output.poll(max_messages=64,timeout_ms=30)
                sample=json.loads((root/'status-l2.json').read_text())
                if sample.get('preopen_reset',{}).get('phase')=='DONE':break
            assert not sample['cleaned']
            assert sample['startup_preparation']['ready'] and order.count('prepare')>=2
            import sqlite3
            with sqlite3.connect((root/day/'l2.sqlite3').as_uri()+'?mode=ro',uri=True) as db:
                assert not db.execute("SELECT 1 FROM meta WHERE k='cached'").fetchall()
            now[0]=timestamp(day,9,30,1);publisher.publish(fact(2))
            deadline=time.monotonic()+4
            while True:
                assert time.monotonic()<deadline and not errors,errors
                ctl.heartbeat()
                messages=output.poll(max_messages=64,timeout_ms=30)
                books=[m.payload for m in messages if m.payload.get('stream')=='l2_book']
                if books:break
            assert books[0]['cache_reset_epoch_ns']==timestamp(day,8,50)
            assert 'cache_reset_epoch_ns' not in books[0]['payload']
            assert thread.is_alive() and not errors
        finally:
            stop.set();thread.join(5)
            assert not thread.is_alive() and not errors,errors
