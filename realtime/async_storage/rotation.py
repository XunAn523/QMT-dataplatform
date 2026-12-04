"""One fenced writer set with bounded native indices and planned physical GC."""
import asyncio
import ctypes
import os
from pathlib import Path
import re
import struct
from hashlib import sha256

from .native import NativeJournal
from .metadata import Backpressure,Conflict,Unavailable
from .files import safe_path


async def joined(operation):
    task=asyncio.ensure_future(operation);cancelled=False
    while True:
        try:return await asyncio.shield(task),cancelled
        except asyncio.CancelledError:cancelled=True


class SetLock:
    def __init__(self, root):
        root=Path(root)
        root.mkdir(parents=True,exist_ok=True)
        path=safe_path(root,'journal-set.lock')
        self.file=path.open('a+b')
        try:
            if not path.stat().st_size:self.file.write(b'\0');self.file.flush()
            self.file.seek(0)
            if os.name=='nt':
                import msvcrt
                msvcrt.locking(self.file.fileno(),msvcrt.LK_NBLCK,1)
            else:
                import fcntl
                fcntl.flock(self.file.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BaseException:
            self.file.close();raise Conflict('Journal set already owned') from None
    def close(self):self.file.close()


def checkpoint(root):
    """Capacity estimate only; native open independently verifies all bytes."""
    slots=[]
    for p in root.glob('checkpoint-*.bin'):
        data=p.read_bytes()
        if len(data)!=4096 or data[:8]!=b'QMTCKP01':raise Conflict('Journal capacity checkpoint format')
        slots.append(struct.unpack_from('<6Q',data,16))
    return max(slots,default=(0,0,0,0,0,0))


def delete_journal(root, directory):
    """Only a PG-planned, closed, exact Journal directory; no recursive rm."""
    target=safe_path(root,directory)
    if not target.exists():return
    entries=list(target.iterdir())
    for path in entries:
        safe_path(root,directory+'/'+path.name)
        if (not path.is_file() or not re.fullmatch(r'owner\.lock|checkpoint-[ab]\.bin|segment-[0-9]{20}\.qjl',path.name)):
            raise Conflict('unrecognized Journal file; preserve for review')
    for path in entries:path.unlink()
    target.rmdir()


class RotatingJournal:
    def __init__(self, root, library, config, metadata, key, base, maximum=8):
        self.root,self.library,self.config=Path(root).resolve(),library,config
        self.metadata,self.key,self.base,self.maximum=metadata,key,base,maximum
        self.writer=self.row=None
        self.serial=asyncio.Lock();self.closed=False
        self.count=self.segment=self.offset=0
        self.ownership=None

    @classmethod
    async def open(cls,*args,**kwargs):
        self=cls(*args,**kwargs)
        self.ownership,cancelled=await joined(asyncio.to_thread(SetLock,self.root/'.journal-owners'/sha256(self.key.encode()).hexdigest()))
        try:
            if cancelled:raise asyncio.CancelledError
            await self._open()
        except BaseException:
            try:
                if self.writer:await joined(self.writer.close())
            finally:self.ownership.close()
            raise
        return self

    async def _open(self):
        self.row=await self.metadata.journal_generation(self.key,self.base,maximum=self.maximum)
        target=await asyncio.to_thread(safe_path,self.root,self.row['directory'])
        # Native initialization performs disk recovery and belongs to an I/O worker.
        wire=self.config.wire()
        def native_open():
            handle=self.library.open(str(target).encode(),ctypes.byref(wire))
            return handle,self.library.last_error().decode(errors='replace') if not handle else ''
        (handle,error),cancelled=await joined(asyncio.to_thread(native_open))
        if not handle:raise Unavailable('native generation open: '+error)
        self.writer=NativeJournal(self.library,target,self.config,_handle=handle)
        if cancelled:
            await self.writer.close();raise asyncio.CancelledError
        _,self.segment,self.offset,self.count,_,_=await asyncio.to_thread(checkpoint,target)

    async def append(self,request,payload,*,control=False):
        async with self.serial:
            if self.closed:raise Unavailable('Journal set closed')
            size=len(payload)+176
            if size>self.config.segment_bytes:raise ValueError('payload cannot fit a segment')
            next_segment=self.segment+(self.offset+size>self.config.segment_bytes)
            if self.count>=self.config.max_records or (next_segment+1)*self.config.segment_bytes>self.config.max_log_bytes:
                await self.writer.close()
                await self.metadata.seal_journal(self.key,self.row['generation'],self.count)
                await self.collect_unpinned()
                await self._open()
            position=await self.writer.append(request,payload,control=control)
            self.count=max(self.count,position['sequence'])
            self.segment,self.offset=position['segment'],position['offset']+position['size']
            return position

    @property
    def directory(self):return self.row['directory']

    async def reserve_capacity(self, sizes):
        """Fail before writing snapshot parts if retained generations cannot fit them."""
        await self.collect_unpinned()
        async with self.metadata._admission(256):
            async with self.metadata._transaction() as db:
                retained=await db.fetchval("SELECT count(*) FROM qmt_storage.journals WHERE deployment=$1 AND journal=$2 "
                    "AND status<>'COLLECTED'",self.metadata.deployment,self.key)
        count,segment,offset=self.count,self.segment,self.offset
        extra=0
        for length in sizes:
            size=length+176
            if size>self.config.segment_bytes:raise Backpressure('snapshot part cannot fit segment')
            next_segment=segment+(offset+size>self.config.segment_bytes)
            if count>=self.config.max_records or (next_segment+1)*self.config.segment_bytes>self.config.max_log_bytes:
                extra+=1;count=segment=offset=0;next_segment=0
            if next_segment!=segment:offset=0
            segment=next_segment;offset+=size;count+=1
        if retained+extra>self.maximum:raise Backpressure('snapshot requires more free Journal generations')

    async def collect_unpinned(self):
        async with self.metadata._admission(256):
            async with self.metadata._transaction() as db:
                rows=await db.fetch("SELECT generation FROM qmt_storage.journals WHERE deployment=$1 AND journal=$2 "
                    "AND status IN ('SEALED','PLANNED') ORDER BY generation LIMIT $3",
                    self.metadata.deployment,self.key,self.maximum)
        collected=[]
        for row in rows:
            try:plan=await self.metadata.plan_journal_gc(self.key,row['generation'])
            except Conflict:continue
            await asyncio.to_thread(delete_journal,self.root,plan['directory'])
            await self.metadata.confirm_journal_gc(self.key,row['generation'],plan['directory'])
            collected.append(row['generation'])
        return collected

    async def close(self):
        async with self.serial:
            if self.closed:return
            self.closed=True
            try:
                if self.writer:await self.writer.close()
            finally:
                if self.ownership:self.ownership.close()

    async def seal(self):
        async with self.serial:
            if self.closed:raise Unavailable('Journal already closed')
            try:
                await self.writer.close()
                await self.metadata.seal_journal(self.key,self.row['generation'],self.count)
            finally:
                self.closed=True
                if self.ownership:self.ownership.close()
