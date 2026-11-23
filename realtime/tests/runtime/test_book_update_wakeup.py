"""Cross-thread latest Book notification without a per-frame consumer FIFO."""
import asyncio
from threading import Thread
from realtime.split_runtime.gateway import GatewayPool

def book(sequence):
    return dict(symbol='600900.SH',source_generation=1,book_sequence=sequence,
        quality='PARTIAL',quality_reasons=[],bids=[],asks=[])

def test_same_loop_notification_does_not_schedule_cross_thread_callback(monkeypatch):
    async def scenario():
        pool=GatewayPool();token=pool.watch_book();loop=asyncio.get_running_loop()
        calls=[];original=loop.call_soon_threadsafe
        monkeypatch.setattr(loop,'call_soon_threadsafe',lambda *a,**kw:(calls.append(a),original(*a,**kw))[1])
        pool.publish('l2_book',book(1))
        assert calls==[]
        assert pool._book_waiters[token]['event'].is_set()
        pool.unwatch_book(token)
    asyncio.run(scenario())

def test_latest_book_published_from_io_thread_wakes_waiting_consumer():
    async def scenario():
        pool=GatewayPool();token=pool.watch_book();version=pool.book_version()
        waiting=asyncio.create_task(pool.wait_book_update(token,version,timeout=1))
        await asyncio.sleep(0)
        worker=Thread(target=lambda:pool.publish('l2_book',book(1)));worker.start();worker.join()
        await waiting
        assert pool.book_version()!=version
        pool.unwatch_book(token)
        assert pool.book_wakeup_metrics()['waiters']==0
    asyncio.run(scenario())

def test_publish_before_wait_cannot_lose_wakeup_and_burst_is_coalesced():
    async def scenario():
        pool=GatewayPool();token=pool.watch_book();version=pool.book_version()
        for n in range(1,1001):pool.publish('l2_book',book(n))
        assert pool.book_wakeup_metrics()['pending']==1
        assert len(pool.values)==1
        await pool.wait_book_update(token,version,timeout=1)
        assert pool.current('l2_book',{'600900.SH'},())[0][1][1]['book_sequence']==1000
        pool.unwatch_book(token)
    asyncio.run(scenario())

def test_other_raw_streams_do_not_wake_book_and_degradation_and_cleanup_do():
    async def scenario():
        pool=GatewayPool();pool.status('l2',True);pool.publish('l2_book',book(1))
        token=pool.watch_book();version=pool.book_version()
        pool.publish('l1_tick',dict(symbol='600900.SH',lastPrice=10))
        assert pool.book_version()==version and pool.book_wakeup_metrics()['pending']==0
        pool.status('l2',False)
        await pool.wait_book_update(token,version,timeout=1)
        version=pool.book_version();pool.clean()
        await pool.wait_book_update(token,version,timeout=1)
        pool.unwatch_book(token)
    asyncio.run(scenario())

def test_slow_consumers_keep_one_notification_each_and_watcher_limit_is_hard():
    import pytest
    async def scenario():
        pool=GatewayPool();tokens=[pool.watch_book() for _ in range(50)]
        with pytest.raises(RuntimeError,match='watcher budget'):pool.watch_book()
        for n in range(1,1001):pool.publish('l2_book',book(n))
        assert pool.book_wakeup_metrics()==dict(waiters=50,pending=50)
        assert len(pool.values)==1
        for token in tokens:pool.unwatch_book(token)
        assert pool.book_wakeup_metrics()==dict(waiters=0,pending=0)
    asyncio.run(scenario())

def test_blocked_book_socket_times_out_without_stalling_other_consumer(monkeypatch):
    import json,time
    from fastapi.testclient import TestClient
    from starlette.websockets import WebSocket
    from realtime.split_runtime.gateway import create_app
    from realtime.split_runtime.protocol import timestamp
    from realtime.ws_gateway.security import TrustedIntranetIdentityProvider
    original=WebSocket.send_text
    async def send(ws,text):
        if ws.query_params.get('slow')=='1' and json.loads(text).get('event_type')=='l2.book':
            await asyncio.Future()
        return await original(ws,text)
    monkeypatch.setattr(WebSocket,'send_text',send)
    pool=GatewayPool();pool.status('l2',True);pool.publish('l2_book',book(1))
    app=create_app(pool=pool,l1_symbols=('600900.SH',),l2_symbols=('600900.SH',),
        identity_provider=TrustedIntranetIdentityProvider(),send_timeout=.05,
        clock=lambda:timestamp('2026-11-05',13,5))
    with TestClient(app) as client:
        with client.websocket_connect('/ws/l2-book?symbols=600900.SH&slow=1') as slow,client.websocket_connect('/ws/l2-book?symbols=600900.SH') as fast:
            assert slow.receive_json()['event_type']=='control.subscribed'
            assert fast.receive_json()['event_type']=='control.subscribed'
            assert fast.receive_json()['payload']['book_sequence']==1
            limit=time.monotonic()+1
            while pool.active!=1 and time.monotonic()<limit:time.sleep(.005)
            assert pool.active==1
            pool.publish('l2_book',book(2))
            assert fast.receive_json()['payload']['book_sequence']==2
    assert pool.active==0 and pool.book_wakeup_metrics()['waiters']==0
