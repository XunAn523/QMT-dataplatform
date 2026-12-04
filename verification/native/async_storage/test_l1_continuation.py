"""Input wake-up boundaries without a database or wall-clock performance claim."""
import asyncio
from threading import Thread

from realtime.async_storage.continuation import Continuation
from realtime.async_storage.l1_worker import cooperative_input
from realtime.split_runtime.l1_pipeline import BoundedFIFO


def test_cross_thread_fifo_arrival_wakes_owner_without_tick_timeout():
    async def run():
        c=Continuation();fifo=BoundedFIFO(max_items=2,max_bytes=100);cooperative_input(fifo,c)
        task=asyncio.create_task(c.run(fifo.take,30))
        await asyncio.sleep(0)
        sender=Thread(target=lambda: fifo.offer('first',size=5));sender.start();sender.join()
        assert await asyncio.wait_for(task,2)=='first'
        assert fifo.offer('second',size=6)
        assert await c.run(fifo.take,30)=='second'
        task=asyncio.create_task(c.run(fifo.take,30));await asyncio.sleep(0)
        fifo.close()
        assert await asyncio.wait_for(task,2) is None
        assert await c.run(fifo.take,30) is None
    asyncio.run(run())


def test_admission_between_empty_read_and_wait_cannot_be_lost():
    async def run():
        c=Continuation();fifo=BoundedFIFO(max_items=2,max_bytes=100)
        original=fifo.take;first=True
        def injected(timeout=0):
            nonlocal first
            result=original(timeout)
            if first:
                first=False;assert fifo.offer('raced',size=5)
            return result
        fifo.take=injected;cooperative_input(fifo,c)
        assert await asyncio.wait_for(c.run(fifo.take,30),2)=='raced'
        fifo.close()
    asyncio.run(run())
