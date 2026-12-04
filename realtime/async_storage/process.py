"""Domain-side admission/immutable queue and isolated storage child lifecycle.

Only startup, epoch sealing and shutdown wait. reserve/commit never perform file,
database or pipe I/O; their credit remains held through the catalog ACK. The
native Book publisher and its consumer do not share these storage allocations.
"""
from collections import deque
from concurrent.futures import Future
from dataclasses import dataclass, asdict
from hashlib import sha256
import json
import os
from pathlib import Path
from queue import Queue
import subprocess
import sys
from threading import Event, Lock, Thread
from uuid import uuid4

from realtime.fit_archive.records import MAX_BYTES, MAX_ROWS, canonical, validate_group, ArchiveError
from .metadata import Backpressure, Conflict
from .native import Configuration
from .transport import read_control, write_control, write_frame, PAYLOAD_BYTES


@dataclass
class Ticket:
    owner: object
    bytes: int
    items: int
    used: bool=False


class ProcessArchive:
    def __init__(self,root,*,dll,dsn,deployment,profile,clickhouse,capacity=4096,byte_budget=32*1024*1024,
                 native=Configuration(),timeout=40):
        if not 4<=capacity<=4096 or not 24*1024*1024<=byte_budget<=32*1024*1024:
            raise ValueError('bounded storage admission profile')
        self.root=Path(root).resolve();self.capacity=capacity;self.byte_budget=byte_budget
        self.epoch=native.epoch;self.deployment=deployment
        self.control_reserve=min(64,capacity//4)
        self.bytes=self.items=0;self.peak_bytes=self.peak_items=0
        self.lock=Lock();self.pending={};self.writers={};self.queue=Queue(maxsize=capacity)
        self.failed=None;self.closed=False;self.ready=Event();self.received={}
        self.last={};self.local_samples=deque(maxlen=65536)
        executable=sys.executable;environment=None
        if os.name=='nt' and sys.prefix!=sys.base_prefix:
            executable=sys._base_executable;environment=dict(os.environ,__PYVENV_LAUNCHER__=sys.executable)
        self.child=subprocess.Popen([executable,'-m','realtime.async_storage.worker'],env=environment,
            cwd=Path(__file__).resolve().parents[2],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,bufsize=0,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0)
        self.reader=Thread(target=self._read,name='qmt-storage-acks',daemon=True)
        self.sender=Thread(target=self._send,name='qmt-storage-send',daemon=True)
        self.reader.start();self.sender.start()
        try:
            self.queue.put_nowait((dict(kind='configure',root=str(self.root),dll=str(dll),dsn=dsn,deployment=deployment,
                profile=profile,clickhouse=clickhouse,native=asdict(native)),None))
            if not self.ready.wait(timeout):raise ArchiveError('storage child startup deadline')
            self.check()
            if self.last.get('kind')!='ready':raise ArchiveError('storage child not ready')
        except BaseException:
            self.abort();raise

    def _failure(self,reason):
        with self.lock:
            if self.failed is None:self.failed=reason
            futures=[task['future'] for task in self.pending.values() if not task['future'].done()]
        for future in futures:future.set_exception(ArchiveError(reason))
        self.ready.set()

    def check(self):
        if self.failed or (self.child.poll() is not None and not self.closed):
            raise ArchiveError(self.failed or 'storage child exited')

    def _send(self):
        try:
            while True:
                item=self.queue.get()
                if item is None:return
                header,payload=item
                write_control(self.child.stdin,header)
                if payload is not None:write_frame(self.child.stdin,payload,PAYLOAD_BYTES)
        except Exception as exc:self._failure('storage transport send: '+type(exc).__name__)

    def _read(self):
        try:
            while message:=read_control(self.child.stdout):
                if message.get('pid')!=self.child.pid:raise Conflict('storage child PID differs')
                if message.get('epoch')!=self.epoch or message.get('deployment')!=self.deployment:
                    raise Conflict('storage completion deployment/epoch differs')
                if message['kind']=='failed':
                    self.last=message
                    # Do not raise and then replace the child cause with the
                    # wrapper's ArchiveError in the generic exception handler.
                    self._failure('storage completion: '+message.get('error','storage failure')+' '+
                        json.dumps(dict(causes=message.get('causes',[])[:8],frames=message.get('frames',[])[:8]),separators=(',',':')))
                    return
                if message['kind']=='ready':
                    self.last=message;self.ready.set();continue
                with self.lock:
                    key=message['id'];pending=self.pending.get(key)
                    if pending is None:raise Conflict('unknown or duplicate storage completion')
                    if message.get('sha256')!=pending['sha256']:raise Conflict('storage completion digest differs')
                    writer=pending.get('writer')
                    if writer is not None:
                        if message.get('last')!=pending['last'] or pending['first']!=writer.durable+1:
                            raise Conflict('storage completion stream/prefix differs')
                        writer.durable=pending['last']
                    self.bytes-=pending['bytes'];self.items-=pending['items']
                    future=pending['future']
                    del self.pending[key]
                    self.last=message
                if not future.done():future.set_result(message)
        except Exception as exc:self._failure('storage completion: '+type(exc).__name__)
        finally:
            with self.lock:outstanding=bool(self.pending)
            if outstanding or (not self.closed and self.last.get('kind')!='closed'):
                self._failure('storage child closed with an unconfirmed tail')

    def _command(self,kind,**values):
        self.check();key=uuid4().hex;body=dict(kind=kind,id=key,epoch=self.epoch,**values)
        checksum=sha256(canonical(body)).hexdigest();body['sha256']=checksum
        future=Future()
        with self.lock:
            if (len(self.pending)>=self.capacity or
                    sum(v['items']==0 for v in self.pending.values())>=self.control_reserve):
                raise Backpressure('storage control queue full')
            self.pending[key]=dict(future=future,sha256=checksum,bytes=0,items=0)
            self.queue.put_nowait((body,None))
        return future

    def writer(self,meta):
        key=meta['run'],meta['shard']
        if key in self.writers:raise Conflict('writer already open')
        self._command('open',meta=meta).result(timeout=30)  # epoch management, before fitting
        writer=StreamWriter(self,meta);self.writers[key]=writer
        return writer

    def reserve(self,bytes_needed,items):
        self.check()
        if type(bytes_needed) is not int or type(items) is not int or bytes_needed<=0 or not 1<=items<=MAX_ROWS:
            raise ValueError('storage reservation bounds')
        with self.lock:
            if (self.closed or self.bytes+bytes_needed>self.byte_budget or self.items+items>self.capacity-self.control_reserve):
                raise Backpressure('required storage admission unavailable')
            self.bytes+=bytes_needed;self.items+=items
            self.peak_bytes=max(self.peak_bytes,self.bytes);self.peak_items=max(self.peak_items,self.items)
        return Ticket(self,bytes_needed,items)

    def cancel(self,ticket):
        with self.lock:
            if ticket.owner is not self or ticket.used:raise Conflict('storage ticket already consumed or foreign')
            ticket.used=True;self.bytes-=ticket.bytes;self.items-=ticket.items

    def _submit(self,ticket,writer,rows):
        self.check()
        if ticket.owner is not self or ticket.used:raise Conflict('invalid storage admission ticket')
        payload=validate_group(rows)
        first,last=rows[0]['seq'],rows[-1]['end']
        if (len(payload)>ticket.bytes or len(rows)>ticket.items or rows[0]['stream']!=writer.meta
                or first!=writer.generated+1 or writer.closing):
            raise Conflict('storage ticket/stream/sequence differs')
        key=uuid4().hex;checksum=sha256(payload).hexdigest();future=Future()
        header=dict(kind='append',id=key,epoch=self.epoch,sha256=checksum,first=first,last=last,meta=writer.meta)
        with self.lock:
            ticket.used=True;self.bytes-=ticket.bytes-len(payload);self.items-=ticket.items-len(rows)
            self.pending[key]=dict(future=future,sha256=checksum,bytes=len(payload),items=len(rows),
                                   writer=writer,first=first,last=last)
            writer.generated=last
            self.queue.put_nowait((header,payload))
        return future

    def health(self):
        with self.lock:
            return dict(queued_bytes=self.bytes,queued_items=self.items,peak_queued_bytes=self.peak_bytes,
                        peak_queued_records=self.peak_items,error=self.failed,child_pid=self.child.pid)

    def close(self,timeout=120):
        if self.closed:return
        try:
            self._command('close').result(timeout=timeout)
            self.closed=True;self.queue.put_nowait(None);self.sender.join(5)
            self.child.stdin.close();self.child.wait(timeout=10);self.reader.join(5)
            if self.child.returncode or self.failed or self.sender.is_alive() or self.reader.is_alive():
                raise ArchiveError('storage child did not close cleanly')
        except BaseException:
            self.abort();raise
        finally:
            if self.child.poll() is not None:self.child.stdout.close()

    def abort(self):
        self.closed=True
        if self.child.poll() is None:self.child.kill()
        self.child.wait(timeout=5)
        try:self.queue.put_nowait(None)
        except Exception:pass
        self.sender.join(5);self.reader.join(5)
        for pipe in (self.child.stdin,self.child.stdout):
            if pipe and not pipe.closed:pipe.close()


class StreamWriter:
    def __init__(self,parent,meta):
        self.parent=parent;self.meta=json.loads(canonical(meta));self.generated=self.durable=0;self.closing=False

    def reserve(self,requests):
        # The native response frame is <=16 MiB; requests <=4 MiB and a bounded
        # per-row metadata allowance. Reserve the expansion BEFORE invoking C++.
        count=len(requests)
        return self.parent.reserve(16*1024*1024+len(canonical(requests))+count*16384,count)

    def submit(self,ticket,rows):return self.parent._submit(ticket,self,rows)

    def health(self,*,required=True):
        return dict(generated=self.generated,local_durable=self.durable,catalog_durable=self.durable,dropped=0,
                    archive_health='DEGRADED' if self.parent.failed else 'OK',**self.parent.health())

    def close(self,timeout=8):
        if self.closing:return
        self.closing=True
        self.parent._command('seal',meta=self.meta,prefix=self.generated).result(timeout=timeout)
        if self.durable!=self.generated:raise ArchiveError('storage stream closed with unknown tail')
