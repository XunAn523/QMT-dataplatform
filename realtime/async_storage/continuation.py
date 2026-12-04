"""Same-thread stackful continuation for the existing ordered L1 domain.

Storage adapters explicitly suspend at an awaitable. There is no monkey patch,
thread pool around the domain, Future.result(), or completion-driven clock.
Only one run may own this continuation; cancellation unwinds that same stack.
"""
import asyncio
from contextvars import copy_context
from dataclasses import dataclass
import inspect
import threading

from greenlet import greenlet, getcurrent


@dataclass(frozen=True)
class Wait:
    operation: object
    phase: str


class Continuation:
    def __init__(self):
        self.thread=threading.get_ident()
        self.loop=asyncio.get_running_loop()
        self.child=None
        self.phase='IDLE'
        self.waits=0

    def wait(self, operation, phase):
        if (threading.get_ident()!=self.thread or getcurrent() is not self.child
                or not inspect.isawaitable(operation)):
            if inspect.iscoroutine(operation):operation.close()
            raise RuntimeError('storage suspension requires the active L1 owner')
        return self.child.parent.switch(Wait(operation,phase))

    async def run(self, function, *args, **kwargs):
        if (self.child is not None or threading.get_ident()!=self.thread
                or asyncio.get_running_loop() is not self.loop):
            raise RuntimeError('L1 continuation already owned or wrong loop')
        child=self.child=greenlet(lambda:function(*args,**kwargs))
        child.gr_context=copy_context()
        self.phase='RUNNING'
        try:
            value=child.switch()
            while not child.dead:
                if not isinstance(value,Wait):raise RuntimeError('invalid domain suspension')
                self.phase=value.phase;self.waits+=1
                try:
                    result=await value.operation
                except BaseException as error:
                    self.phase='RUNNING'
                    value=child.throw(error)
                else:
                    self.phase='RUNNING'
                    value=child.switch(result)
            return value
        finally:
            self.phase='IDLE';self.child=None
