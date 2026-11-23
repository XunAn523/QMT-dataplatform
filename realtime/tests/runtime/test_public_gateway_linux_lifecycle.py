"""Four real processes on temporary loopback ports and private synthetic IPC."""
import asyncio
from dataclasses import replace
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
from threading import Event,Thread
import time
import urllib.request
import pytest

pytestmark=pytest.mark.skipif(sys.platform!='linux',reason='real fcntl and UNIX IPC lifecycle requires Linux')


def test_four_processes_read_owned_ipc_and_function_exit_does_not_stop_originals(tmp_path):
    from realtime.gateway_layout import PORTS
    from realtime.runtime.live_stages import QmtSourceLivePublisher
    from realtime.runtime.shared_source_control import SharedSourceControlPublisher
    from realtime.runtime.zmq_live_bus import ZmqLivePublisher
    from realtime.tests.runtime.test_original_public_gateway import fact
    from realtime.streaming.contracts import FeedKind
    roles=list(PORTS);ports={}
    for role in roles:
        with socket.socket() as s:s.bind(('127.0.0.1',0));ports[role]=s.getsockname()[1]
    endpoints={k:'ipc://'+str(tmp_path/(k+'.ipc')) for k in ('raw','control','l1','l2')}
    stop=Event();errors=[];ready=Event();processes={};handles=[]
    root=Path(__file__).resolve().parents[3]
    def produce():
        try:
            from contextlib import ExitStack
            with ExitStack() as stack:
                pubs={k:stack.enter_context(ZmqLivePublisher(e,high_watermark=64,producer_replica_id=
                    'qmt-source-control' if k=='control' else 'split-'+k if k in ('l1','l2') else 'synthetic-raw')) for k,e in endpoints.items()}
                raw=QmtSourceLivePublisher(pubs['raw']);sample=fact(FeedKind.L1_TICK)
                controls=SharedSourceControlPublisher(pubs['control'],session_id=sample.source_session_id,
                    generation=sample.source_generation,subscription_manifest_sha256='f'*64)
                ready.set();n=0
                while not stop.wait(.05):
                    n+=1;controls.heartbeat()
                    for j,feed in enumerate((FeedKind.L1_TICK,FeedKind.L2_ORDER)):
                        item=fact(feed,2*n+j)
                        raw.publish(item)
                    for lane in ('l1','l2'):
                        pubs[lane].try_publish('split.'+lane,sequence=2*n,payload=dict(kind='status',lane=lane,
                            ready=True,source_available=True,sdk_manifest_verified=True))
                        value=(dict(symbol='600900.SH',period='1m',bar_label_ns=n) if lane=='l1' else
                            dict(symbol='600900.SH',book_sequence=n,quality='PARTIAL',quality_reasons=['TEST'],bids=[],asks=[]))
                        pubs[lane].try_publish('split.'+lane,sequence=2*n+1,
                            payload=dict(kind='data',stream='bars' if lane=='l1' else 'l2_book',payload=value))
        except Exception as e:errors.append(repr(e));ready.set()
    producer=Thread(target=produce);producer.start();assert ready.wait(3) and not errors
    try:
        for role in roles:
            c=dict(role=role[:2] if role.endswith('_raw') else role,listen_host='127.0.0.1',gateway_port=ports[role],
                l1_symbols=['600900.SH'],l2_symbols=['600900.SH'],max_connections=2,
                # Exercise the same role-owned root contract as load_config().
                state_root=str(tmp_path/('original-public-gateway-'+role[:2] if role.endswith('_raw')
                                        else 'function-public-gateway-'+role)))
            if role.endswith('_raw'):
                c.update(raw_endpoint=endpoints['raw'],control_endpoint=endpoints['control'],source_manifest_sha256='f'*64)
                code='from realtime.original_public_gateway import run_gateway;run_gateway('+repr(c)+')'
            else:
                c['input_endpoint']=endpoints[role[:2]]
                code=('import realtime.function_public_gateway as f;from realtime.split_runtime.protocol import timestamp;'
                    'import realtime.split_runtime.service as s;s.backend=lambda c:object();old=f.make_app;'
                    "f.make_app=lambda *a,**k:old(*a,**k,clock=lambda:timestamp('2026-11-09',13));"
                    'f.run_gateway('+repr(c)+')')
            handle=(tmp_path/(role+'.log')).open('wb');handles.append(handle)
            processes[role]=subprocess.Popen([sys.executable,'-c',code],cwd=root,stdout=handle,stderr=subprocess.STDOUT,
                env=dict(os.environ,PYTHONPATH=str(root),DATA_PLATFORM_RELEASE='a'*40))
        deadline=time.monotonic()+8
        pending=set(roles)
        while pending and time.monotonic()<deadline:
            for role in list(pending):
                try:
                    with urllib.request.urlopen(f'http://127.0.0.1:{ports[role]}/health',timeout=.3) as r:value=json.load(r)
                    if value['ready'] is True:pending.remove(role)
                except Exception:pass
            time.sleep(.05)
        assert not errors and not pending,{r:(tmp_path/(r+'.log')).read_text()[-3000:] for r in pending}
        assert len({p.pid for p in processes.values()})==4
        async def verify():
            import websockets
            routes={'l1_raw':'/ws/poller/l1/quote','l2_raw':'/ws/poller/l2/order','l1_features':'/ws/bars','l2_features':'/ws/l2-book'}
            for role,route in routes.items():
                async with websockets.connect(f'ws://127.0.0.1:{ports[role]}{route}?symbols=600900.SH',open_timeout=2) as ws:
                    assert json.loads(await asyncio.wait_for(ws.recv(),2))['event_type']=='control.subscribed'
                    value=json.loads(await asyncio.wait_for(ws.recv(),2))
                    assert value['event_type'] not in ('unavailable','heartbeat')
            for role in ('l1_features','l2_features'):
                processes[role].terminate();processes[role].wait(5)
            for role,route in (('l1_raw','/ws/quote'),('l2_raw','/ws/poller/l2/order')):
                assert processes[role].poll() is None
                async with websockets.connect(f'ws://127.0.0.1:{ports[role]}{route}?symbols=600900.SH') as ws:
                    assert json.loads(await asyncio.wait_for(ws.recv(),2))['event_type']=='control.subscribed'
                    assert json.loads(await asyncio.wait_for(ws.recv(),2))['event_type']=='raw.latest'
        asyncio.run(verify())
    finally:
        for p in processes.values():
            if p.poll() is None:p.terminate()
        for p in processes.values():
            try:p.wait(5)
            except subprocess.TimeoutExpired:p.kill();p.wait(3)
        stop.set();producer.join(5)
        for h in handles:h.close()
    assert not errors and not producer.is_alive()
