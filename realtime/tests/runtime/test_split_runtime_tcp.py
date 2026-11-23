import asyncio
import json
import socket
from threading import Thread
import time

import uvicorn
import websockets

from realtime.split_runtime.gateway import GatewayPool, create_app
from realtime.split_runtime.protocol import timestamp
from realtime.ws_gateway.security import TrustedIntranetIdentityProvider


def test_fifty_loopback_tcp_ws_connections_receive_latest_without_sdk():
    pool = GatewayPool()
    pool.publish('l1_tick', dict(symbol='600900.SH', source_time_ns=1, stale=None))
    candidate = create_app(pool=pool, l1_symbols=('600900.SH',), l2_symbols=('600900.SH',),
        identity_provider=TrustedIntranetIdentityProvider(), clock=lambda: timestamp('2026-11-02', 13))
    listener = socket.socket()
    listener.bind(('127.0.0.1', 0))
    port = listener.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(candidate, log_level='error', lifespan='off', ws='websockets'))
    thread = Thread(target=server.run, kwargs={'sockets': [listener]}, daemon=True)
    thread.start()
    clients = []
    async def verify():
        try:
            for _ in range(50):
                ws = await websockets.connect(f'ws://127.0.0.1:{port}/ws/quote?symbols=600900.SH', open_timeout=2)
                clients.append(ws)
                assert json.loads(await asyncio.wait_for(ws.recv(), 2))['event_type'] == 'control.subscribed'
                value = json.loads(await asyncio.wait_for(ws.recv(), 2))
                assert value['payload']['symbol'] == '600900.SH'
            assert pool.active == 50 and len(pool.values) == 1
        finally:
            await asyncio.gather(*(ws.close() for ws in clients))
    try:
        deadline = time.monotonic() + 3
        while not server.started and time.monotonic() < deadline:
            time.sleep(.01)
        assert server.started
        asyncio.run(verify())
    finally:
        server.should_exit = True
        thread.join(5)
        listener.close()
    assert not thread.is_alive()
