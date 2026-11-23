"""Loopback WS closing delivery; no production traffic."""
from fastapi.testclient import TestClient
from realtime.split_runtime.gateway import GatewayPool, create_app
from realtime.split_runtime.protocol import timestamp
from realtime.ws_gateway.security import TrustedIntranetIdentityProvider
from realtime.tests.runtime.test_l1_source_gateway import state as source_state
from realtime.tests.runtime.l1_source_fixtures import source_tick


def test_existing_bar_connection_drains_but_new_connection_is_closed():
    day='2026-11-04';end=timestamp(day,15);clock=[end+2_000_000_000]
    pool=GatewayPool();pool.status('l1',True,
        source_timeline=source_state(end+2_000_000_000,symbol='600900.SH'))
    pool.publish('bars',dict(symbol='600900.SH',period='1m',label_ns=end-60_000_000_000,close=10))
    app=create_app(pool=pool,l1_symbols=('600900.SH',),l2_symbols=('600900.SH',),
        identity_provider=TrustedIntranetIdentityProvider(),clock=lambda:clock[0])
    with TestClient(app) as client:
        with client.websocket_connect('/ws/bars?symbols=600900.SH') as ws:
            assert ws.receive_json()['event_type']=='control.subscribed'
            assert ws.receive_json()['event_type']=='bar.final'
            clock[0]=end+3_100_000_000
            pool.publish('bars',dict(symbol='600900.SH',period='1m',label_ns=end,close=12))
            pool.status('l1',True,source_timeline=source_state(end+3_000_000_000,closed=True,symbol='600900.SH'))
            value=ws.receive_json()
            assert value['event_type']=='bar.final' and value['payload']['close']==12
            with client.websocket_connect('/ws/bars?symbols=600900.SH') as after:
                assert after.receive_json()['event_type']=='control.subscribed'
                assert after.receive_json()['reason']=='SESSION_CLOSED'
            clock[0]=end+10_000_000_001
            assert ws.receive_json()['reason']=='SESSION_CLOSED'
        pool.publish('l1_tick',dict(symbol='600900.SH',lastPrice=13,stale=None))
        with client.websocket_connect('/ws/quote?symbols=600900.SH') as raw:
            assert raw.receive_json()['event_type']=='control.subscribed'
            assert raw.receive_json()['payload']['lastPrice']==13


def test_real_wal_decision_and_ipc_deliver_last_bar_to_an_existing_ws(tmp_path):
    from uuid import uuid4
    from realtime.runtime.zmq_live_bus import ZmqLivePublisher,ZmqLiveSubscriber
    from realtime.tests.runtime.test_l1_closing_finalization import lane,END,DEADLINE
    from realtime.tests.runtime.test_l1_wal_minute_build import event
    clock=[DEADLINE-1]
    pool=GatewayPool();pool.status('l1',True,
        source_timeline=source_state(END-1_000_000_000,symbol='600000.SH'))
    url='inproc://closing-delivery-'+uuid4().hex
    app=create_app(pool=pool,l1_symbols=('600000.SH',),l2_symbols=(),
        identity_provider=TrustedIntranetIdentityProvider(),clock=lambda:clock[0])
    with ZmqLivePublisher(url,high_watermark=8,observe_subscriptions=True) as output, \
         ZmqLiveSubscriber((url,),topics=('split.l1',),high_watermark=8) as incoming, \
         lane(tmp_path) as (engine,state,raw,sent,incidents,io),TestClient(app) as client:
        output.wait_for_test_subscription('split.l1')
        def emit(stream,payload):
            return True if stream!='bars' else output.try_publish('split.l1',sequence=1,
                payload=dict(kind='data',stream='bars',payload=payload))
        engine.emit=emit
        with client.websocket_connect('/ws/bars?symbols=600000.SH') as ws:
            assert ws.receive_json()['event_type']=='control.subscribed'
            assert ws.receive_json()['reason']=='NO_KNOWN_DATA'
            engine.ingest(raw,END-500_000_000)
            closing=event(END,offset_ms=0,seq=3,price=12,volume=103,amount=1035)
            engine.ingest(closing,DEADLINE+1,admitted_at_ns=DEADLINE-1)
            source_tick(engine,DEADLINE+2,close_ready=True)
            messages=incoming.poll(max_messages=8,timeout_ms=200)
            assert len(messages)==1
            payload=messages[0].payload['payload']
            assert state.get('next:'+raw.symbol)==len(engine.ends)
            assert payload['label_ns']==END and payload['close']==12
            clock[0]=DEADLINE+3
            pool.publish('bars',payload)
            delivered=ws.receive_json()
            assert delivered['event_type']=='bar.final' and delivered['payload']==payload
