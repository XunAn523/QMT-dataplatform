"""Real loopback HTTP403 at the unchanged ten-connection raw cap; no SDK."""
from contextlib import ExitStack
import json,socket,time
from threading import Thread
from types import SimpleNamespace

import uvicorn
from websockets.sync.client import connect

from realtime.original_public_gateway import OriginalLatest,make_app
from scripts.verify.monitor_acceptance_window import Sink
from scripts.verify.monitor_split_trading_day import CaptureFirstObserver
from tests.test_monitor_split_trading_day import profile


def test_capacity_refusal_is_not_auth_failure_and_recovers_one_serial_slot(tmp_path):
    core=OriginalLatest(role='l2',l1_symbols=('600900.SH',),l2_symbols=('600900.SH',))
    listener=socket.socket();listener.bind(('127.0.0.1',0));port=listener.getsockname()[1]
    app=make_app(core,max_connections=10)
    server=uvicorn.Server(uvicorn.Config(app,log_level='error',lifespan='off',ws='websockets-sansio'))
    thread=Thread(target=server.run,kwargs={'sockets':[listener]},daemon=True);thread.start()
    (tmp_path/'capture').mkdir()
    sink=Sink(tmp_path/'capture',disk=lambda _:SimpleNamespace(free=100*1024**3))
    clients=[];waits=[]
    try:
        deadline=time.monotonic()+5
        while not server.started and time.monotonic()<deadline:time.sleep(.01)
        assert server.started
        base=f'ws://127.0.0.1:{port}';route='/ws/poller/l2/order'
        with ExitStack() as stack:
            for _ in range(10):
                ws=stack.enter_context(connect(base+route+'?symbols=600900.SH',proxy=None,open_timeout=2,close_timeout=.5,ping_interval=None))
                clients.append(ws);assert json.loads(ws.recv(timeout=2))['event_type']=='control.subscribed'
            assert core.pool.active==10
            p=profile();p.update(base_url=base,trade_date='2099-01-01',probe_symbol='600900.SH')
            instance=CaptureFirstObserver(sink,time.time()+20,tmp_path/'STOP',p)
            def release_one(delay):
                waits.append(delay);assert delay==10
                # The Mock advances the requested backoff by releasing ONLY a
                # socket owned by this test. Production code really waits 10s.
                clients[0].close()
                until=time.monotonic()+2
                while core.pool.active!=9 and time.monotonic()<until:time.sleep(.01)
                assert core.pool.active==9
            instance.wait=release_one
            assert instance.original_probe(route)
            assert waits==[10] and instance.errors[route]==1 and not instance.stop.is_set()
            assert all(ws.ping().wait(1) for ws in clients[1:])
            assert core.pool.active<=10
    finally:
        sink.close();server.should_exit=True;thread.join(5);listener.close()
    assert not thread.is_alive() and core.pool.active==0
    import gzip
    records=[]
    for p in (tmp_path/'capture').glob('capture-*.jsonl.gz'):
        with gzip.open(p,'rt',encoding='utf8') as f:records.extend(json.loads(line) for line in f)
    refused=[r for r in records if r['kind']=='original_probe_failure']
    assert len(refused)==1 and refused[0]['diagnostics']['http_status']==403
    assert refused[0]['diagnostics']['classification']=='HTTP_403_CAPACITY_OBSERVED'
    assert any(r['kind']=='original_probe_recovered' and not r['coverage_gap_recovered'] for r in records)
