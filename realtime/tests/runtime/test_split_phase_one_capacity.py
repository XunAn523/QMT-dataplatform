"""Functional phase-one population on loopback, not a production load test."""
from contextlib import ExitStack
from fastapi.testclient import TestClient
from realtime.split_runtime.gateway import GatewayPool,create_app
from realtime.split_runtime.protocol import timestamp
from realtime.ws_gateway.security import TrustedIntranetIdentityProvider


def test_fifteen_books_and_fifty_connections_share_fifteen_entries():
    symbols=tuple(f'{600001+i:06d}.SH' for i in range(15))
    pool=GatewayPool();pool.status('l2',True)
    for symbol in symbols:
        pool.publish('l2_book',dict(symbol=symbol,source_generation=1,book_sequence=1,quality='PARTIAL',
            quality_reasons=['UNIT_UNVERIFIED'],bids=[dict(level=1,price=10,quantity=100)],asks=[]))
    app=create_app(pool=pool,l1_symbols=symbols,l2_symbols=symbols,
        identity_provider=TrustedIntranetIdentityProvider(),clock=lambda:timestamp('2026-11-04',10))
    with TestClient(app) as client,ExitStack() as stack:
        clients=[]
        for _ in range(50):
            ws=stack.enter_context(client.websocket_connect('/ws/l2-book?symbols='+','.join(symbols)))
            clients.append(ws)
            assert ws.receive_json()['event_type']=='control.subscribed'
            assert {ws.receive_json()['payload']['symbol'] for _ in symbols}==set(symbols)
        assert pool.active==50 and len(pool.values)==15
        assert pool.used_bytes==sum(len(v[2]) for v in pool.values.values())
        for symbol in symbols:
            pool.publish('l2_book',dict(symbol=symbol,source_generation=1,book_sequence=2,
                quality='PARTIAL',quality_reasons=['UNIT_UNVERIFIED'],bids=[dict(level=1,price=11,quantity=110)],asks=[]))
        for ws in clients:
            updates=[ws.receive_json()['payload'] for _ in symbols]
            assert {v['symbol'] for v in updates}==set(symbols)
            assert all(v['book_sequence']==2 for v in updates)
    assert pool.active==0


def test_four_roles_fifty_consumers_follow_ten_ten_ten_twenty_budgets(monkeypatch):
    from dataclasses import replace
    from realtime.original_public_gateway import OriginalLatest,make_app as raw_app
    from realtime.function_public_gateway import FunctionPool,make_app as function_app
    from realtime.tests.runtime.test_original_public_gateway import fact
    from realtime.streaming.contracts import FeedKind
    monkeypatch.setenv('DATA_PLATFORM_PREOPEN_RESET','disabled')
    symbols=tuple(f'{600001+i:06d}.SH' for i in range(15))
    l1=OriginalLatest(role='l1',l1_symbols=symbols,l2_symbols=symbols)
    l2=OriginalLatest(role='l2',l1_symbols=symbols,l2_symbols=symbols)
    bars=FunctionPool('l1_features');books=FunctionPool('l2_features')
    for symbol in symbols:
        assert l1.ingest(replace(fact(FeedKind.L1_TICK),symbol=symbol),authorized=True)
        for feed in (FeedKind.L2_QUOTE,FeedKind.L2_ORDER,FeedKind.L2_TRANSACTION):
            assert l2.ingest(replace(fact(feed),symbol=symbol),authorized=True)
        bars.pool.publish('bars',dict(symbol=symbol,period='1m',label_ns=timestamp('2026-11-10',9,31),quality='PARTIAL'))
        books.pool.publish('l2_book',dict(symbol=symbol,source_generation=1,book_sequence=1,
            quality='PARTIAL',quality_reasons=[],bids=[],asks=[]))
    for pool,lane in ((l1.pool,'l1'),(l2.pool,'l2'),(bars.pool,'l1'),(books.pool,'l2')):pool.status(lane,True)
    clock=lambda:timestamp('2026-11-10',10)
    groups=[(raw_app(l1,max_connections=10),l1.pool,'/ws/quote',10),
        (raw_app(l2,max_connections=10),l2.pool,'/ws/poller/l2/quote',10),
        (function_app(bars,l1_symbols=symbols,l2_symbols=symbols,max_connections=10,clock=clock),bars.pool,'/ws/bars',10),
        (function_app(books,l1_symbols=symbols,l2_symbols=symbols,max_connections=20,clock=clock),books.pool,'/ws/l2-book',20)]
    with ExitStack() as stack:
        clients=[]
        for app,pool,path,limit in groups:
            client=stack.enter_context(TestClient(app))
            for _ in range(limit):
                ws=stack.enter_context(client.websocket_connect(path+'?symbols='+','.join(symbols)+'&periods=1m'))
                assert ws.receive_json()['event_type']=='control.subscribed'
                assert {ws.receive_json()['payload']['symbol'] for _ in symbols}==set(symbols)
                clients.append(ws)
            assert pool.active==limit
        assert len(clients)==50
        assert [len(pool.values) for _,pool,_,_ in groups]==[15,45,15,15]
    assert all(pool.active==0 for _,pool,_,_ in groups)
