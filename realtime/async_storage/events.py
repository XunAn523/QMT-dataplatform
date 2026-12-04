"""Native immutable payloads plus PostgreSQL-authoritative ordered event heads."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from hashlib import sha256
from pathlib import Path
import time
from uuid import uuid4

from .metadata import Metadata,Receipt,Policy,canonical,Conflict,Backpressure,Unavailable
from .native import Library,NativeJournal,Configuration
from .files import native_payload
from .rotation import RotatingJournal


class EventStore:
    def __init__(self,root,config):
        self.root=Path(root).resolve();self.config=config
        self.heads={};self.proofs={};self.dependencies={}
        self.metadata=self.journal=None
        self.failed=None;self.closed=False
        self.io=ThreadPoolExecutor(max_workers=1,thread_name_prefix='qmt-l1-recovery')
        self.pending_reads=0
        self.timings=[]

    @classmethod
    async def open(cls,root,dll,dsn,deployment,profile,*,config=Configuration(),policy=Policy(),fault=None,
                   journal_key='l1',journal_directory='data',receipt_stream='l1-journal',read_only=False,migration_token=None):
        self=cls(root,config)
        self.receipt_stream=receipt_stream
        try:
            if (self.root/'.qmt-restore-incomplete').exists():raise Unavailable('restore is incomplete; writer startup forbidden')
            marker=self.root/'.qmt-migration-incomplete'
            if marker.exists() and (migration_token is None or marker.read_text('ascii')!=migration_token):
                raise Unavailable('offline migration is incomplete; writer startup forbidden')
            self.metadata=await Metadata.open(dsn,deployment,config.epoch,profile,receipts=self,policy=policy,fault=fault)
            if not read_only:
                self.journal=await RotatingJournal.open(self.root,Library(dll),config,self.metadata,journal_key,journal_directory)
            return self
        except BaseException:
            await self.close()
            raise

    def check(self):
        if self.closed or self.failed:raise Unavailable('L1 persistence requires recovery') from self.failed

    @asynccontextmanager
    async def pin(self,receipt_id):
        receipt=self.proofs.get(receipt_id)
        if receipt is None:raise Conflict('no matching native durable completion')
        yield receipt

    async def head(self,namespace):
        self.check()
        if namespace not in self.heads:self.heads[namespace]=await self.metadata.event_head(namespace)
        return dict(self.heads[namespace])

    async def append(self,namespace,payload,*,control=False,recovery=True):
        self.check()
        if self.journal is None:raise Unavailable('read-only store cannot append')
        if not isinstance(payload,bytes):raise ValueError('immutable encoded event required')
        head=await self.head(namespace) if recovery else dict(revision=0,checksum=bytes(32))
        revision=head['revision']+1
        request=sha256(canonical([namespace,revision,head['checksum'].hex(),sha256(payload).hexdigest()])).hexdigest()
        if not recovery:request=sha256(canonical([request,uuid4().hex])).hexdigest()
        started=time.perf_counter_ns()
        try:
            position=await self.journal.append(request[:32],payload,control=control)
            if len(self.timings)<65536:self.timings.append((time.perf_counter_ns()-started)/1000)
            directory=self.journal.directory
            stream=self.receipt_stream if self.journal.row['generation']==0 else self.receipt_stream+':'+str(self.journal.row['generation'])
            receipt=Receipt(request,stream,self.config.epoch,position['sequence'],position['sequence'],
                sha256(payload).hexdigest(),len(payload),dict(format='qmt.journal.v1',directory=directory,position=position),'local_durable')
            self.proofs[request]=receipt
            await self.metadata.register_receipt('receipt:'+request,request)
            if recovery:
                result=await self.metadata.append_event('event:'+request,namespace,revision,head['checksum'].hex(),request)
                self.heads[namespace]=dict(revision=revision,checksum=bytes.fromhex(result.value['checksum']))
                self.dependencies[namespace]=dict(revision=revision,receipt=request,checksum=result.value['checksum'])
            return receipt
        except BaseException as error:
            self.failed=error
            raise
        finally:self.proofs.pop(request,None)

    async def read_receipt(self,receipt):
        self.check()
        if self.pending_reads>=16:raise Backpressure('L1 recovery read capacity')
        self.pending_reads+=1
        future=asyncio.get_running_loop().run_in_executor(self.io,native_payload,self.root,receipt['location'])
        cancelled=False
        try:
            while True:
                try:
                    payload=await asyncio.shield(future)
                    break
                except asyncio.CancelledError:cancelled=True
            if cancelled:raise asyncio.CancelledError
            if len(payload)!=receipt['payload_bytes'] or sha256(payload).digest()!=receipt['payload_sha256']:
                raise Conflict('L1 immutable recovery payload differs')
            return payload
        finally:self.pending_reads-=1

    async def restore(self,namespace,apply):
        """Freeze a PG head and replay a bounded page at a time, never all history."""
        expected=await self.head(namespace);revision=0;checksum=bytes(32)
        base=await self.metadata.event_base(namespace)
        if base:
            apply(await self.read_snapshot(base))
            revision,checksum=base['revision'],base['checksum']
        while revision<expected['revision']:
            page=await self.metadata.event_page(namespace,after=revision)
            if not page:raise Conflict('L1 recovery history has a hole')
            for row in page:
                if row['revision']>expected['revision']:break
                if row['revision']!=revision+1 or row['previous']!=checksum:raise Conflict('L1 recovery order differs')
                payload=await self.read_receipt(row)
                checksum=sha256(checksum+sha256(payload).digest()).digest()
                if checksum!=row['checksum']:raise Conflict('L1 event chain checksum differs')
                apply(payload)
                revision=row['revision']
                self.dependencies[namespace]=dict(revision=revision,receipt=row['receipt_id'],checksum=checksum.hex())
        if checksum!=expected['checksum'] or await self.metadata.event_head(namespace)!=expected:
            raise Conflict('L1 recovery cut changed')
        return expected

    async def read_snapshot(self,base):
        if not base.get('parts'):return await self.read_receipt(base)
        if len(base['parts'])>256:raise Conflict('snapshot part quota')
        bodies=[];total=0
        for ordinal,part in enumerate(base['parts']):
            if part['ordinal']!=ordinal:raise Conflict('snapshot part order differs')
            body=await self.read_receipt(part);total+=len(body)
            if total>128*1024*1024:raise Conflict('snapshot logical byte quota')
            bodies.append(body)
        payload=b''.join(bodies)
        if sha256(payload).digest()!=base['snapshot_sha256']:raise Conflict('snapshot content differs')
        return payload

    async def compact(self,namespace,payload):
        head=await self.head(namespace)
        if not payload or len(payload)>128*1024*1024:raise Backpressure('snapshot logical byte quota')
        size=self.config.max_payload
        parts=[payload[i:i+size] for i in range(0,len(payload),size)]
        if len(parts)>256:raise Backpressure('snapshot part quota')
        await self.journal.reserve_capacity([len(p) for p in parts])
        receipts=[]
        try:
            for part in parts:
                receipt=await self.append(namespace,part,control=True,recovery=False)
                receipts.append(receipt.receipt_id)
            await self.metadata.compact_event_parts(namespace,head['revision'],head['checksum'].hex(),receipts,sha256(payload).hexdigest())
        except BaseException as error:
            self.failed=error
            raise
        return head

    async def close(self):
        if self.closed:return
        try:
            if self.journal:await self.journal.close()
        finally:
            try:
                if self.metadata:await self.metadata.close()
            finally:
                self.closed=True
                await asyncio.to_thread(self.io.shutdown,wait=True,cancel_futures=False)
