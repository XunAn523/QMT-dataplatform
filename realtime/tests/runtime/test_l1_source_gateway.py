"""ST06 SC35-SC40: query/WS business state belongs to the source owner."""
from fastapi.testclient import TestClient
import pytest
import time

from realtime.split_runtime.gateway import GatewayPool,create_app
from realtime.split_runtime.l1_source_clock import L1SourceClock
from realtime.split_runtime.protocol import timestamp
from realtime.ws_gateway.security import TrustedIntranetIdentityProvider

DAY='2026-11-19';SYMBOL='688449.SH'


def state(source=None,*,closed=False,cleaned=False,day=DAY,symbol=SYMBOL):
    c=L1SourceClock(source_identity=('source-gateway-test',7),symbols=(symbol,))
    if source is not None:c.observe(source,symbol)
    return dict(c.snapshot(),publication_closed=closed,closing_phase='DRAINED' if closed else 'OPEN',cleaned=cleaned)


def app(pool,wall,restore=None):
    return create_app(pool=pool,l1_symbols=(SYMBOL,),l2_symbols=(),clock=lambda:wall,
        identity_provider=TrustedIntranetIdentityProvider(),restore=restore)


@pytest.mark.parametrize('wall',[timestamp(DAY,8),timestamp(DAY,16),timestamp('2026-11-20',16)])
def test_sc35_source_day_selects_recovery_even_when_gateway_wall_disagrees(wall):
    pool=GatewayPool();pool.status('l1',True,source_timeline=state(timestamp(DAY,13)))
    calls=[]
    def restore(day,symbol,period,limit,**kwargs):
        calls.append(day);return {'available':True,'bars':[{'source_day':day}]}
    with TestClient(app(pool,wall,restore)) as client:
        response=client.get('/api/v1/realtime/bars/recover',params={'symbol':SYMBOL})
        assert response.status_code==200 and response.json()['available']
        assert calls==[DAY]


@pytest.mark.parametrize('wall',[timestamp(DAY,8),timestamp(DAY,16),timestamp('2026-11-20',16)])
def test_sc36_ws_does_not_close_before_owner_source_progress(wall):
    pool=GatewayPool();pool.status('l1',True,source_timeline=state(timestamp(DAY,13,5)))
    payload=dict(symbol=SYMBOL,period='1m',label_ns=timestamp(DAY,13,5),close=37)
    pool.publish('bars',payload)
    with TestClient(app(pool,wall)) as client,client.websocket_connect('/ws/bars?symbols='+SYMBOL) as ws:
        assert ws.receive_json()['event_type']=='control.subscribed'
        assert ws.receive_json()['payload']==payload


def test_sc37_existing_ws_drains_final_version_and_new_ws_uses_source_closed():
    pool=GatewayPool();pool.status('l1',True,source_timeline=state(timestamp(DAY,14,59)))
    pool.publish('bars',dict(symbol=SYMBOL,period='1m',label_ns=timestamp(DAY,14,59),close=37))
    with TestClient(app(pool,timestamp(DAY,8))) as client:
        with client.websocket_connect('/ws/bars?symbols='+SYMBOL) as ws:
            assert ws.receive_json()['event_type']=='control.subscribed'
            assert ws.receive_json()['payload']['close']==37
            pool.publish('bars',dict(symbol=SYMBOL,period='1m',label_ns=timestamp(DAY,15),close=38))
            pool.status('l1',True,source_timeline=state(timestamp(DAY,15,0,3),closed=True))
            assert ws.receive_json()['payload']['close']==38
            assert ws.receive_json()['reason']=='SESSION_CLOSED'
            with client.websocket_connect('/ws/bars?symbols='+SYMBOL) as after:
                assert after.receive_json()['event_type']=='control.subscribed'
                assert after.receive_json()['reason']=='SESSION_CLOSED'


def test_waiting_source_and_explicit_cleanup_have_different_recovery_reasons():
    pool=GatewayPool()
    with TestClient(app(pool,timestamp(DAY,16))) as client:
        assert client.get('/api/v1/realtime/bars/recover',params={'symbol':SYMBOL}).json()['reason']=='WAITING_SOURCE_TIME'
        pool.clean(reason='DAILY_CLEANUP')
        assert client.get('/api/v1/realtime/bars/recover',params={'symbol':SYMBOL}).json()['reason']=='SESSION_CLEANED'


def test_sc39_old_health_sample_does_not_mutate_last_book_time_or_quality():
    from realtime.tests.runtime.test_book_update_wakeup import book
    pool=GatewayPool();pool.status('l2',True)
    pool.publish('l2_book',book(1));before=pool.current('l2_book',{'600900.SH'},())[0][1][1]
    pool.sources['l2']=(True,time.monotonic()-999)
    after=pool.current('l2_book',{'600900.SH'},())[0][1][1]
    assert before==after


def test_source_state_cannot_be_reopened_by_stale_status():
    pool=GatewayPool();pool.status('l1',True,source_timeline=state(timestamp(DAY,15,0,3),closed=True))
    pool.status('l1',True,source_timeline=state(timestamp(DAY,13)))
    assert pool.l1_session_state()['reason']=='SESSION_CLOSED'
