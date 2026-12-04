"""Explicit synchronous facade restricted to the dedicated audit I/O thread."""
import asyncio
from threading import get_ident

from .events import EventStore
from .continuation import Continuation
from .audit import AuditLog,DeliveryJournal


class ThreadAuditLog:
    def __init__(self,owner,*,max_items=100000,max_bytes=64*1024*1024,delivery=None):
        settings=getattr(owner,'async_storage_settings',None)
        if settings is None:raise ValueError('explicit asynchronous storage settings required for audit worker')
        self.thread=get_ident();self.runner=asyncio.Runner()
        async def start():
            self.store=await EventStore.open(**settings)
            self.continuation=Continuation()
            self.log=await self.continuation.run(AuditLog,self.store,self.continuation,'audit:'+owner.lane,
                lane=owner.lane,max_items=max(100000,max_items*4) if delivery else max_items,
                max_bytes=max(64*1024*1024,max_bytes*4) if delivery else max_bytes)
            self.target=DeliveryJournal(self.log,*delivery) if delivery else self.log
        try:self.runner.run(start())
        except BaseException:
            if getattr(self,'store',None):self.runner.run(self.store.close())
            self.runner.close();raise
    def __getattr__(self,name):
        target=object.__getattribute__(self,'target')
        operation=getattr(target,name)
        if not callable(operation):raise AttributeError(name)
        def call(*args,**kwargs):
            if get_ident()!=self.thread:raise RuntimeError('audit facade must stay on its I/O thread')
            return self.runner.run(self.continuation.run(operation,*args,**kwargs))
        return call
    def close(self):
        if get_ident()!=self.thread:raise RuntimeError('audit close must join its owner')
        try:
            self.target.close()
            self.runner.run(self.store.close())
        finally:self.runner.close()


class ThreadDeliveryJournal(ThreadAuditLog):
    def __init__(self,owner,max_items,max_bytes):
        super().__init__(owner,max_items=max_items,max_bytes=max_bytes,delivery=(max_items,max_bytes))
