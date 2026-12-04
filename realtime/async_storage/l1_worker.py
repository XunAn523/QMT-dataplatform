"""L1's existing single owner, suspended at explicit asynchronous storage ports."""
import asyncio
import json
from pathlib import Path
from threading import Event,get_ident
import time
from uuid import uuid4

from realtime.split_runtime.l1_service import L1BarWorker
from realtime.split_runtime.infra import AsyncLatestIO
from realtime.split_runtime.l1_history import CachedCommittedHistory
from realtime.split_runtime.protocol import day_of,timestamp
from realtime.maintenance.preopen_reset import PreopenReset,POLICY
from .continuation import Continuation
from .events import EventStore
from .session import SessionState
from .wal import L1MinuteWal
from .loss import L1LossSpool
from .delta import DeltaView
from .metadata import canonical


async def owned(future):
    cancelled=False
    while True:
        try:result=await asyncio.shield(future);break
        except asyncio.CancelledError:cancelled=True
    if cancelled:raise asyncio.CancelledError
    return result


class CooperativeStop:
    def __init__(self,event,c):self.event,self.c=event,c
    def set(self):self.event.set()
    def is_set(self):return self.event.is_set()
    def wait(self,timeout=None):
        if get_ident()!=self.c.thread:return self.event.wait(timeout)
        async def poll():
            deadline=None if timeout is None else time.monotonic()+timeout
            while not self.event.is_set():
                if deadline is not None and time.monotonic()>=deadline:return False
                await asyncio.sleep(.01 if deadline is None else min(.01,max(0,deadline-time.monotonic())))
            return True
        return self.c.wait(poll(),'WAIT_CONTROL')


def cooperative_input(incoming,c):
    """Wake the owner on actual FIFO admission; retain the original tick timeout."""
    loop=asyncio.get_running_loop();ready=asyncio.Event()
    take,offer,close=incoming.take,incoming.offer,incoming.close
    def wake():
        try:loop.call_soon_threadsafe(ready.set)
        except RuntimeError:
            if not loop.is_closed():raise
    def enqueue(*args,**kwargs):
        accepted=offer(*args,**kwargs)
        if accepted:wake()
        return accepted
    def finish():close();wake()
    async def wait(timeout):
        ready.clear()
        value=take()  # Admission between the first read and clear cannot be lost.
        if value is not None or incoming._closed:return value
        try:await asyncio.wait_for(ready.wait(),timeout)
        except TimeoutError:pass
        return take()
    def receive(timeout=0):
        value=take()
        if value is None and timeout:value=c.wait(wait(timeout),'WAIT_INPUT')
        return value
    incoming.offer,incoming.take,incoming.close=enqueue,receive,finish


class DurableReset(PreopenReset):
    def __init__(self,ports,scope):
        super().__init__(scope,journal=None)
        self.ports=ports;self.saved=None;self.revision=0
        rows=ports.c.wait(ports.store.metadata.state_page('l1-control'),'WAIT_CONTROL_RECOVERY')
        for row in rows:
            if row['key']=='preopen:'+scope:self.saved=json.loads(row['payload']);self.revision=row['revision']

    def _write(self):
        self.revision+=1
        self.ports.c.wait(self.ports.store.metadata.state_batch('reset:'+uuid4().hex,'l1-control',
            [('preopen:'+self.scope,self.revision,canonical(self.status))]),'WAIT_RESET_RECEIPT')
        self.saved=dict(self.status)

    def run(self,now_ns,action):
        cutoff=self.cutoff(now_ns)
        saved=self.saved
        if (cutoff and self._attempted!=self._day and saved and saved.get('day')==self._day
                and saved.get('policy')==POLICY and saved.get('phase') in {'DONE','FAILED','STARTED'}):
            self._attempted=self._day
            phase='DONE' if saved['phase']=='DONE' else 'FAILED'
            self.status.update(phase=phase,previous_pid=saved.get('pid'),cold_start=True)
            if phase=='FAILED':self.status['error_type']=saved.get('error_type','InterruptedReset');self._write()
            return False
        return super().run(now_ns,action)


class Ports:
    def __init__(self,store,c):self.store,self.c=store,c
    def session(self,owner,day):return SessionState(self.store,self.c,owner,day)
    def wal(self,**kwargs):return L1MinuteWal(self.store,self.c,**kwargs)
    def loss(self,**kwargs):return L1LossSpool(self.store,self.c,**kwargs)

    def call_io(self,fn,*args,**kwargs):
        future=asyncio.get_running_loop().run_in_executor(self.store.io,lambda:fn(*args,**kwargs))
        return self.c.wait(owned(future),'WAIT_STORAGE_WORKER')

    def io(self,operation):
        ports=self
        class IO(AsyncLatestIO):
            def close(self,*args,**kwargs):return ports.call_io(super().close,*args,**kwargs)
            def timing_metrics(self):
                from realtime.standalone.diagnostics import thread_locations
                result=super().timing_metrics()
                if self._busy:result['worker']=thread_locations({'writer':self._thread})
                return result
        return IO(operation)

    def history(self,backend,**kwargs):
        ports=self
        class History(CachedCommittedHistory):
            def close(self):return ports.call_io(super().close)
        return History(backend,**kwargs)

    def has_session(self,day):
        rows=self.c.wait(self.store.metadata.state_page('session:l1:'+day,limit=1),'WAIT_SESSION_LOOKUP')
        return bool(rows)

    def clear_wal(self,namespace):
        page=self.c.wait(self.store.metadata.event_page(namespace,limit=1),'WAIT_CLEANUP_INVENTORY')
        base=self.c.wait(self.store.metadata.event_base(namespace),'WAIT_CLEANUP_SNAPSHOT')
        if not page and base is None:return
        payload=self.c.wait(self.store.read_snapshot(base) if base else self.store.read_receipt(page[0]),'WAIT_CLEANUP_READ')
        identity=json.loads(payload)['identity']
        view=DeltaView(self.store,self.c,namespace,identity,('state','facts','commits','receipts','auction','consumed'))
        with view.transaction():
            for table,rows in view.tables.items():
                for key in tuple(rows):view.set(table,key)
        view.compact()
        view.close()

    def clean_session(self,*,owner,state,now_ns,io,storage=None,wals=(),close_wal=None,incident):
        day=state.day
        if day_of(now_ns)!=day or now_ns<timestamp(day,15,40):raise ValueError('session cleanup after 15:40 required')
        if state.get('cleaned',False):return False
        io.close();cursor=''
        while batch:=state.pending_after(cursor,limit=64):
            for key,value,_ in batch:incident('DAY_END_UNCONFIRMED_WRITE',value.get('bar',{}).get('symbol',''),{'key':key})
            cursor=batch[-1][0]
        if close_wal:close_wal()
        if storage:self.call_io(storage.clean_day,day,io_joined=True)
        for root in wals:
            root=Path(root)
            if root.parent!=owner.root/day or not root.name.startswith('l1-minute-wal-'):
                raise ValueError('cleanup WAL outside session ownership')
            self.clear_wal('wal:'+day+':'+root.name)
        state.clean();return True

    def clear_preopen(self,now_ns):
        day=day_of(now_ns)
        if not timestamp(day,8,50)<=now_ns<timestamp(day,9,15):raise ValueError('preopen reset window required')
        inventory=self.c.wait(self.store.metadata.l1_inventory(),'WAIT_CLEANUP_INVENTORY')
        counts=dict(session_files=0,wal_files=0,pruned_old_files=0)
        for namespace in inventory['wals']:
            if namespace.split(':',2)[1]<=day:self.clear_wal(namespace);counts['wal_files']+=1
        for namespace in inventory['sessions']:
            when=namespace.removeprefix('session:l1:')
            if when<=day:
                self.c.wait(self.store.metadata.session_reset('preopen:'+uuid4().hex,namespace,cleaned=False,day=when),'WAIT_SESSION_CLEANUP')
                counts['session_files']+=1
        return dict(counts,storage='native_journal_postgresql',physical_gc='AS5')


class AsyncL1BarWorker(L1BarWorker):
    def __init__(self,*args,storage_settings,**kwargs):
        self.storage_settings=storage_settings;self.storage_ports=None;self.continuation=None
        self._storage_ready=Event()
        super().__init__(*args,**kwargs)

    def wait_ready(self,timeout=40):
        if not self._storage_ready.wait(timeout) or self.view()['failed']:
            raise RuntimeError('L1 storage startup recovery did not complete')

    def _run(self):
        async def run():
            store=None
            try:
                store=await EventStore.open(**self.storage_settings)
                c=self.continuation=Continuation();self.storage_ports=ports=Ports(store,c)
                self.clean_session=ports.clean_session
                self._stop=CooperativeStop(self._stop,c)
                cooperative_input(self.incoming,c)
                def domain():
                    self.morning=DurableReset(ports,'l1-worker')
                    self._storage_ready.set()
                    super(AsyncL1BarWorker,self)._run()
                await c.run(domain)
            except Exception as error:
                with self._lock:
                    self._failed=True;self._view=dict(self._view,error_type=type(error).__name__,storage='native_pg')
                self.incident('L1_ASYNC_STORAGE_FAILED','',dict(error_type=type(error).__name__))
            finally:
                if store:
                    try:await store.close()
                    except Exception as error:
                        with self._lock:
                            self._failed=True;self._view=dict(self._view,shutdown_errors=[type(error).__name__])
                self._storage_ready.set()
        asyncio.run(run())

    def view(self):
        result=super().view()
        c=self.continuation
        return dict(result,storage='native_pg',storage_phase=c.phase if c else 'STARTING',storage_waits=c.waits if c else 0)
