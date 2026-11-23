"""Rare input evidence and per-connection successful-send accounting."""
import asyncio,json
from types import SimpleNamespace
import pytest


def test_each_slow_worker_event_keeps_identity_even_below_previous_maximum():
    from realtime.split_runtime.hotpath import InputObservations
    observer=InputObservations(('600900.SH',));seen=[]
    for seq,elapsed in ((1,3_000_000),(2,1_000_000),(3,1_500_000)):
        identity=lambda seq=seq:dict(symbol='600900.SH',feed_kind='l2_quote',source_sequence=seq)
        row=observer.record(outcome='fitted',admitted=True,elapsed_ns=elapsed,cpu_ns=200,
            identity=identity,group=('600900.SH','l2_quote'),sequence=seq,stages={})
        if row is not None:seen.append(row['source_sequence'])
    assert seen==[1,2,3]
    assert observer.metrics()['admitted_histogram']['ge_1ms']==3


def test_stale_selected_book_does_not_advance_successful_send_ordinal(monkeypatch):
    from fastapi.testclient import TestClient
    from starlette.websockets import WebSocket
    from realtime.split_runtime.gateway import GatewayPool,create_app
    from realtime.split_runtime.protocol import timestamp
    from realtime.ws_gateway.security import TrustedIntranetIdentityProvider
    pool=GatewayPool();pool.status('l2',True)
    a,b='600900.SH','600519.SH'
    def book(symbol,n):return dict(symbol=symbol,source_generation=1,book_sequence=n,
        quality='PARTIAL',quality_reasons=[],bids=[],asks=[])
    for symbol in (a,b):pool.publish('l2_book',book(symbol,1))
    original_updates=pool.book_updates
    # Stable order deliberately makes B become stale while awaiting A.
    def updates(*args,**kwargs):
        rows,version=original_updates(*args,**kwargs)
        return sorted(rows,key=lambda row:row[0][1]!=a),version
    monkeypatch.setattr(pool,'book_updates',updates)
    original_send=WebSocket.send_text
    async def send(ws,text):
        event=json.loads(text)
        if event.get('event_type')=='l2.book' and event['payload']['symbol']==a and event['payload']['book_sequence']==2:
            pool.publish('l2_book',book(b,3));await asyncio.sleep(0)
        await original_send(ws,text)
    monkeypatch.setattr(WebSocket,'send_text',send)
    app=create_app(pool=pool,l1_symbols=(a,),l2_symbols=(a,b),
        identity_provider=TrustedIntranetIdentityProvider(),clock=lambda:timestamp('2026-11-18',14))
    with TestClient(app) as client,client.websocket_connect('/ws/l2-book?symbols='+a+','+b) as ws:
        assert ws.receive_json()['event_type']=='control.subscribed'
        assert {ws.receive_json()['payload']['symbol'],ws.receive_json()['payload']['symbol']}=={a,b}
        client.portal.call(lambda:(pool.publish('l2_book',book(a,2)),pool.publish('l2_book',book(b,2))))
        rows=[ws.receive_json()['payload'],ws.receive_json()['payload']]
        assert {(r['symbol'],r['book_sequence']) for r in rows}=={(a,2),(b,3)}
    metrics=pool.book_population_metrics()
    assert metrics['coalesced_versions']==1
    assert metrics['stale_selections']==1
    assert metrics['send_attempts']==metrics['send_completed']+metrics['send_failed']+metrics['inflight_attempts']


def test_actual_inflight_attempt_is_visible_before_send_returns():
    from realtime.split_runtime.gateway import GatewayPool
    pool=GatewayPool();pool.book_send_started(initial=True)
    metrics=pool.book_population_metrics()
    assert metrics['send_attempts']==1 and metrics['inflight_attempts']==1
    assert metrics['send_completed']==metrics['send_failed']==0
    pool.observe_book_send(('l2_book','600900.SH',''),1,100,initial=True,registered=True)
    pool.book_send_finished(False)
    metrics=pool.book_population_metrics()
    assert metrics['send_attempts']==metrics['initial_attempts']==metrics['send_failed']==1
    assert metrics['inflight_attempts']==0
