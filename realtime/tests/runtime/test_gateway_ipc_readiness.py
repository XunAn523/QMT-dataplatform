"""Readiness, bounded delivery and idle maintenance without a 10 ms poll."""
import asyncio
import json
from types import SimpleNamespace

from realtime.split_runtime.gateway_ipc import GatewayIpcPump
from realtime.split_runtime.gateway import GatewayPool
from realtime.split_runtime.protocol import envelope
from realtime.split_runtime.infra import encode


class Subscriber:
    def __init__(self):
        self.ready = asyncio.Event()
        self.messages = []
        self.waits = 0

    def iter_poll(self, *, max_messages, timeout_ms=0):
        for _ in range(min(max_messages, len(self.messages))):
            yield self.messages.pop(0)
        if not self.messages:
            self.ready.clear()

    async def wait_readable(self, *, timeout_ms):
        self.waits += 1
        try:
            await asyncio.wait_for(self.ready.wait(), timeout_ms / 1000)
        except TimeoutError:
            return False
        return True


def test_post_poll_arrival_wakes_without_fixed_sleep_and_idle_stops():
    async def scenario():
        sub = Subscriber()
        stop = asyncio.Event()
        seen = []
        pump = GatewayIpcPump(sub, lambda msg: (seen.append(msg), stop.set()), lambda: None)
        task = asyncio.create_task(pump.run(stop))
        await asyncio.sleep(0)
        sub.messages.append('first')
        sub.ready.set()
        await asyncio.wait_for(task, 1)
        assert seen == ['first']
        assert sub.waits == 1
        idle = GatewayIpcPump(Subscriber(), lambda msg: None, lambda: None, maintenance_seconds=.001)
        stop = asyncio.Event()
        task = asyncio.create_task(idle.run(stop))
        await asyncio.sleep(.005)
        stop.set()
        await asyncio.wait_for(task, .1)
        assert idle.metrics()['maintenance_runs'] >= 1
    asyncio.run(scenario())


def test_burst_is_incremental_bounded_and_yields_to_consumers():
    async def scenario():
        sub = Subscriber()
        sub.messages = list(range(600))
        stop = asyncio.Event()
        seen, turns = [], []
        def deliver(msg):
            seen.append(msg)
            if len(seen) == 600:
                stop.set()
        pump = GatewayIpcPump(sub, deliver, lambda: None, max_messages=64, max_ns=250000)
        task = asyncio.create_task(pump.run(stop))
        while not task.done():
            turns.append(len(seen))
            await asyncio.sleep(0)
        await task
        assert seen == list(range(600))
        assert any(0 < n < 600 for n in turns)
        assert pump.metrics()['largest_batch'] <= 64
        assert pump.metrics()['messages'] == 600
    asyncio.run(scenario())


def test_book_wire_cache_matches_envelope_and_keeps_old_version_trace():
    pool = GatewayPool()
    key = ('l2_book', '600900.SH', '')
    def book(n):
        return dict(symbol=key[1], book_sequence=n, source_generation=1,
                    quality='PARTIAL', quality_reasons=[], bids=[], asks=[])
    trace = dict(boot_id='boot', input_mono_ns=10, event_key='e', book_sequence=1)
    pool.publish('l2_book', book(1), trace=trace)
    item = pool.values[key]
    pool.publish('l2_book', book(2))
    assert json.loads(item.wire_text(11)) == envelope('l2_book', book(1), 11)
    pool.observe_book_send(key, item[0], 12, boot_id='boot', publication=item)
    assert pool.hotpath_metrics()['streaming']['count'] == 1
    assert pool.hotpath_metrics()['unverified'] == 0
    assert pool.wire_cache_bytes > 0
    pool.clean()
    assert pool.wire_cache_bytes == 0


def test_real_zmq_readiness_rearms_and_cancellation_preserves_socket():
    import zmq
    from realtime.runtime.zmq_live_bus import ZmqLiveSubscriber
    async def scenario():
        context = zmq.Context()
        pub = context.socket(zmq.PUB)
        port = pub.bind_to_random_port('tcp://127.0.0.1')
        sub = ZmqLiveSubscriber((f'tcp://127.0.0.1:{port}',), topics=('test',), high_watermark=32, context=context)
        try:
            await asyncio.sleep(.05)
            for _ in range(2):
                waiter = asyncio.create_task(sub.wait_readable(timeout_ms=500))
                await asyncio.sleep(0)
                pub.send_multipart([b'test', b'payload'])
                assert await waiter
                assert sub._socket.recv_multipart() == [b'test', b'payload']
            waiter = asyncio.create_task(sub.wait_readable(timeout_ms=1000))
            await asyncio.sleep(0)
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
            assert not sub._socket.closed
        finally:
            sub.close()
            pub.close(0)
            context.term()
    asyncio.run(scenario())
