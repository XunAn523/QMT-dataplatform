"""Fifteen-symbol latest Book delivery to real localhost clients; no SDK/production IPC."""
import asyncio,json,socket,time
from hashlib import sha256
from threading import Thread,Event

import pytest,uvicorn
from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus

from realtime.split_runtime.gateway import GatewayPool,create_app
from realtime.split_runtime.hotpath import BOOT_ID
from realtime.split_runtime.infra import encode
from realtime.split_runtime.protocol import timestamp
from realtime.ws_gateway.security import TrustedIntranetIdentityProvider
from scripts.verify.acceptance_resources import resident_bytes,write_test_evidence

SYMBOLS=('000333.SZ','000538.SZ','000651.SZ','000858.SZ','002032.SZ','300342.SZ',
    '600519.SH','600900.SH','600938.SH','600941.SH','601088.SH','603601.SH','688126.SH','688449.SH','688981.SH')
BASE=timestamp('2026-11-20',13,1)


def payload(symbol,sequence):
    index=SYMBOLS.index(symbol)
    return dict(symbol=symbol,book_sequence=sequence,source_generation=1,quality='COMPLETE',quality_reasons=[],
        source_time_ns=BASE+sequence,trigger_source_time_ns=BASE+sequence,sdk_received_time_ns=BASE+sequence+1000,
        bids=[dict(level=n+1,price=100+index-n*.01,quantity=100*(n+1)) for n in range(10)],
        asks=[dict(level=n+1,price=101+index+n*.01,quantity=200*(n+1)) for n in range(10)])


def event_trace(symbol,sequence):
    now=time.monotonic_ns()-10000
    return dict(trace_version=2,boot_id=BOOT_ID,input_mono_ns=now,worker_started_mono_ns=now+10,
        raw_projected_mono_ns=now+20,normalized_mono_ns=now+30,fit_started_mono_ns=now+40,
        fit_done_mono_ns=now+50,book_projected_mono_ns=now+60,publication_started_mono_ns=now+70,
        event_key=f'isolated:{symbol}:{sequence}',source_session_id='ISOLATED_TCP_ONLY',source_generation=1,
        source_sequence=sequence*15+SYMBOLS.index(symbol),symbol=symbol,feed_kind='l2_quote',
        raw_payload_sha256='a'*64,worker_pid=1,worker_release='b'*40,book_sequence=sequence)


class StallOneBookSender:
    """Fixture-only backpressure at the ASGI send await on one REAL socket.

    Deterministic stalling avoids pretending the OS send buffer must fill after
    a small Book. All other clients still traverse real TCP/WS end to end.
    """
    def __init__(self,app):self.app=app;self.entered=Event();self.cancelled=Event();self.calls=0
    async def __call__(self,scope,receive,send):
        slow=scope['type']=='websocket' and b'isolated_slow=1' in scope.get('query_string',b'')
        async def wrapped(message):
            if slow and message['type']=='websocket.send' and '"event_type":"l2.book"' in message.get('text',''):
                self.calls+=1;self.entered.set()
                try:await asyncio.Event().wait()
                finally:self.cancelled.set()
            await send(message)
        return await self.app(scope,receive,wrapped if slow else send)


@pytest.mark.parametrize('connections',[1,20])
def test_real_book_clients_latest_hashes_limits_and_slow_sender_isolation(tmp_path,connections):
    pool=GatewayPool();pool.status('l2',True)
    app=create_app(pool=pool,l1_symbols=(),l2_symbols=SYMBOLS,max_connections=20,
        identity_provider=TrustedIntranetIdentityProvider(),clock=lambda:BASE,send_timeout=2)
    stall=StallOneBookSender(app)
    listener=socket.socket();listener.bind(('127.0.0.1',0));port=listener.getsockname()[1]
    server=uvicorn.Server(uvicorn.Config(stall,log_level='error',lifespan='off',ws='websockets-sansio'))
    thread=Thread(target=server.run,kwargs={'sockets':[listener]},daemon=True);thread.start()
    before_rss=resident_bytes();report={}
    async def scenario():
        clients=[];readers=[];stop=asyncio.Event();errors=[];latest={};frames={};scopes={}
        slow_index=0 if connections==20 else None
        base=f'ws://127.0.0.1:{port}/ws/l2-book?symbols='
        async def reader(index,ws):
            try:
                while not stop.is_set():
                    message=json.loads(await ws.recv())
                    if message.get('event_type')!='l2.book':continue
                    value=message['payload'];symbol=value['symbol'];sequence=value['book_sequence']
                    assert symbol in scopes[index]
                    assert value==payload(symbol,sequence)
                    assert message['event_id']==sha256(encode(value)).hexdigest()
                    assert sequence>latest[index].get(symbol,0),'Book version regressed or duplicated'
                    latest[index][symbol]=sequence;frames[index]+=1
            except asyncio.CancelledError:raise
            except Exception as error:errors.append(dict(client=index,error=type(error).__name__,reason=str(error)))
        async def until(predicate,timeout=3):
            deadline=time.monotonic()+timeout
            while not predicate():
                assert not errors,errors
                assert time.monotonic()<deadline,'localhost consumer condition timed out'
                await asyncio.sleep(.005)
        try:
            for index in range(connections):
                scope=SYMBOLS if index<2 else SYMBOLS[(index%3)*5:(index%3+1)*5]
                scopes[index]=scope;latest[index]={};frames[index]=0
                ws=await connect(base+','.join(scope)+('&isolated_slow=1' if index==slow_index else ''),
                    proxy=None,open_timeout=3,close_timeout=.5,max_queue=4,max_size=2*1024**2,ping_interval=None)
                clients.append(ws)
                assert json.loads(await asyncio.wait_for(ws.recv(),3))['event_type']=='control.subscribed'
                if index!=slow_index:readers.append(asyncio.create_task(reader(index,ws)))
            assert pool.active==connections
            if connections==20:
                with pytest.raises(InvalidStatus) as denied:
                    async with connect(base+SYMBOLS[0],proxy=None,open_timeout=2):pass
                assert denied.value.response.status_code==403
            healthy=[i for i in range(connections) if i!=slow_index]
            for sequence in range(1,9):
                for symbol in SYMBOLS:
                    trace=event_trace(symbol,sequence)
                    pool.publish('l2_book',payload(symbol,sequence),trace=trace,
                        received_mono_ns=trace['publication_started_mono_ns']+10)
                if sequence==1:
                    await until(lambda:all(set(latest[i])==set(scopes[i]) for i in healthy))
                await asyncio.sleep(.02)
            await until(lambda:all(all(latest[i].get(s)==8 for s in scopes[i]) for i in healthy))
            if slow_index is not None:
                assert stall.entered.is_set() and not stall.cancelled.is_set(), 'healthy clients did not finish while slow send was blocked'
                assert stall.calls==1 and pool.active==20
                await until(stall.cancelled.is_set,timeout=3)
                await until(lambda:pool.active==19)
            population=pool.book_population_metrics()
            assert population['send_failed']==(1 if connections==20 else 0)
            assert population['send_attempts']==population['send_completed']+population['send_failed']
            assert population['inflight_attempts']==0
            precise=pool.precise_metrics()
            assert precise['initial_cache']['attempts']>0 and precise['streaming']['attempts']>0
            assert not errors and pool.active<=20 and len(pool.values)==15
            assert all(len(row['dirty'])<=len(row['symbols']) for row in pool._book_waiters.values())
            report.update(connections=connections,healthy_clients=len(healthy),symbols=len(SYMBOLS),
                rounds=8,final_book_sequence=8,frames=frames,population=population,
                initial_attempts=precise['initial_cache']['attempts'],streaming_attempts=precise['streaming']['attempts'],
                pool_entries=len(pool.values),pool_bytes=pool.used_bytes,
                slow_injection='one ASGI send await held until existing 2s timeout' if slow_index is not None else None,
                healthy_finished_before_slow_timeout=connections==20,errors=errors)
        finally:
            stop.set()
            for task in readers:task.cancel()
            await asyncio.gather(*readers,return_exceptions=True)
            await asyncio.gather(*(ws.close() for ws in clients),return_exceptions=True)
    try:
        deadline=time.monotonic()+5
        while not server.started and time.monotonic()<deadline:time.sleep(.01)
        assert server.started
        asyncio.run(scenario())
    finally:
        server.should_exit=True;thread.join(5);listener.close()
    assert not thread.is_alive() and pool.active==pool.pending==0
    assert pool.book_wakeup_metrics()==dict(waiters=0,pending=0)
    report.update(scope='isolated localhost real TCP; no production feed/SDK; not market latency evidence',
        rss_before_bytes=before_rss,rss_after_bytes=resident_bytes(),server_thread_exited=True,
        active_after_close=pool.active,pending_after_close=pool.pending,watchers_after_close=0,**{'pass':True})
    (tmp_path/'report.json').write_text(json.dumps(report,indent=2),encoding='utf8')
    write_test_evidence(f'book-consumers-{connections}.json',report)
