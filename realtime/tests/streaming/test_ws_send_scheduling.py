"""A fast send must not allocate a Task; blocked sends still time out."""
import asyncio
from types import SimpleNamespace

import pytest

from realtime.legacy_compat.app import _send, LegacyCompatibilityConfig
from realtime.ws_gateway.app import _bounded_send_encoded, _bounded_send_json


class Socket:
    def __init__(self, blocked=False):
        self.blocked = blocked
        self.messages = []
        self.closed = None

    async def send_text(self, value):
        if self.blocked:
            await asyncio.Event().wait()
        self.messages.append(value)

    send_bytes = send_text
    send_json = send_text

    async def close(self, **kwargs):
        self.closed = kwargs


@pytest.mark.parametrize('kind', ['legacy', 'json', 'text', 'binary'])
def test_fast_send_without_child_tasks_and_timeout(kind):
    async def send(ws):
        if kind == 'legacy':
            await _send(ws, {'value': 1}, LegacyCompatibilityConfig(send_timeout_seconds=.01))
        elif kind == 'json':
            await _bounded_send_json(ws, {'value': 1}, SimpleNamespace(send_timeout_seconds=.01))
        else:
            await _bounded_send_encoded(ws, b'raw' if kind == 'binary' else 'text', SimpleNamespace(send_timeout_seconds=.01))

    async def run():
        loop = asyncio.get_running_loop()
        allocated = []
        def factory(loop, coro, **kwargs):
            allocated.append(coro)
            return asyncio.Task(coro, loop=loop, **kwargs)
        loop.set_task_factory(factory)
        try:
            ws = Socket()
            await send(ws)
            assert len(ws.messages) == 1
            assert not allocated
            blocked = Socket(blocked=True)
            with pytest.raises(TimeoutError):
                await send(blocked)
            assert not allocated
            if kind == 'legacy':
                assert blocked.closed['code'] == 4408
        finally:
            loop.set_task_factory(None)
    asyncio.run(run())


def test_outer_cancellation_is_not_swallowed():
    async def run():
        async with asyncio.TaskGroup() as tasks:
            task = tasks.create_task(_bounded_send_encoded(Socket(True), 'text', None))
            await asyncio.sleep(0)
            task.cancel()
        assert task.cancelled()
    asyncio.run(run())
