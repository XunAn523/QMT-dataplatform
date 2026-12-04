"""C ABI adapter for the native append service, owned by a storage event loop.

No JSON protocol and no disk calls in try_append/poll. Opening/recovering and
joined close are management operations. Cancellation never releases borrowed
read destinations before the native completion or joined close.
"""
from __future__ import annotations
import asyncio
import ctypes as C
from dataclasses import dataclass, asdict
from hashlib import sha256
from pathlib import Path
import struct
import threading

from .metadata import Backpressure, CommitUnknown, Conflict, Unavailable


class Options(C.Structure):
    _fields_ = [(k,C.c_uint64) for k in ('version','bytes','epoch','stream','max_payload','segment_bytes',
        'pool_bytes','queue_bytes','queue_items','control_reserve','max_records','max_log_bytes','group_window_us','recovery_only')]


class Completion(C.Structure):
    _fields_ = [(k,C.c_uint64) for k in ('version','id_hi','id_lo','epoch','stream','sequence','segment','offset','size','outcome','error')]
    _fields_ += [('payload_sha256',C.c_ubyte*32),('record_sha256',C.c_ubyte*32)]


@dataclass(frozen=True)
class Configuration:
    epoch: int = 1
    stream: int = 1
    max_payload: int = 16*1024*1024
    segment_bytes: int = 32*1024*1024
    pool_bytes: int = 64*1024*1024
    queue_bytes: int = 32*1024*1024
    queue_items: int = 4096
    control_reserve: int = 64
    max_records: int = 65536
    max_log_bytes: int = 256*1024*1024
    group_window_us: int = 1000
    recovery_only: int = 0

    def wire(self):
        fields = asdict(self)
        if any(type(v) is not int or not 0 <= v < 2**63 for v in fields.values()):
            raise ValueError('native options require bounded integers')
        return Options(1,C.sizeof(Options),**fields)


class Library:
    def __init__(self, path):
        self.path = Path(path).resolve()
        self.dll = d = C.CDLL(str(self.path))
        for key, args, result in (
            ('abi_version',[],C.c_uint64),('build',[],C.c_char_p),('last_error',[],C.c_char_p),
            ('open',[C.c_char_p,C.POINTER(Options)],C.c_void_p),
            ('try_append',[C.c_void_p,C.c_uint64,C.c_uint64,C.c_void_p,C.c_uint64,C.c_int],C.c_int),
            ('try_read',[C.c_void_p,C.c_uint64,C.c_uint64,C.c_void_p,C.c_uint64],C.c_int),
            ('try_poll',[C.c_void_p,C.POINTER(Completion)],C.c_int),
            ('inspect',[C.c_void_p,C.c_uint64,C.c_uint64,C.POINTER(Completion)],C.c_int),
            ('failed',[C.c_void_p],C.c_int),('close',[C.c_void_p],C.c_int),('destroy',[C.c_void_p],None),
        ):
            fn = getattr(d,'qmt_storage_'+key); fn.argtypes=args; fn.restype=result
            setattr(self,key,fn)
        if self.abi_version() != 1 or C.sizeof(Options) != 112 or C.sizeof(Completion) != 152:
            raise Conflict('native storage ABI differs')

    def check(self, result):
        if result == -1:
            raise Unavailable('native storage: '+self.last_error().decode('utf8',errors='replace'))
        return result


def identity(value):
    if not isinstance(value,str) or len(value) != 32:
        raise ValueError('128-bit request identity required')
    try:
        raw = bytes.fromhex(value)
    except ValueError:
        raise ValueError('invalid request identity') from None
    if len(raw) != 16 or not any(raw) or value != raw.hex():
        raise ValueError('canonical nonzero request identity required')
    return struct.unpack('>QQ',raw)


def position(c):
    return dict(request_id=struct.pack('>QQ',c.id_hi,c.id_lo).hex(),epoch=c.epoch,stream=c.stream,
                sequence=c.sequence,segment=c.segment,offset=c.offset,size=c.size,
                payload_sha256=bytes(c.payload_sha256).hex(),record_sha256=bytes(c.record_sha256).hex())


@dataclass
class Pending:
    future: asyncio.Future
    size: int
    checksum: bytes | None
    destination: object = None
    started: int = 0


class NativeJournal:
    def __init__(self, library, root, config=Configuration(), *, _handle=None):
        self.library = library
        self.config = config
        self.root = Path(root).resolve() if _handle is None else Path(root)
        if '\0' in str(self.root):
            raise ValueError('invalid Journal root')
        wire = config.wire()
        self.handle = library.open(str(self.root).encode('utf8'),C.byref(wire)) if _handle is None else _handle
        if not self.handle:
            raise Unavailable('native storage open: '+library.last_error().decode('utf8',errors='replace'))
        self.owner = threading.get_ident()
        self.pending = {}
        self.bytes = 0
        self.closed = False
        self.failed = None
        self.loop = asyncio.get_running_loop()
        self.poller = None if config.recovery_only else self.loop.create_task(self._poll())

    def _own(self):
        if threading.get_ident() != self.owner or asyncio.get_running_loop() is not self.loop:
            raise Unavailable('Journal endpoint owner thread/event loop differs')

    def _before(self, request_id, size):
        self._own(); parts = identity(request_id)
        if self.closed or self.failed:
            raise Unavailable('Journal endpoint unavailable')
        if size > self.config.max_payload:
            raise ValueError('native payload limit')
        if request_id in self.pending:
            raise Conflict('request already outstanding on this endpoint')
        if len(self.pending) >= self.config.queue_items or self.bytes+size > self.config.queue_bytes:
            raise Backpressure('native adapter completion byte/item budget')
        return parts

    @staticmethod
    def _accepted(code):
        if code == 1:
            raise Backpressure('native Journal queue/pool capacity')
        if code == 2:
            raise Unavailable('native Journal rejected admission')

    def try_append(self, request_id, payload, *, control=False):
        if not isinstance(payload,bytes):
            raise ValueError('immutable encoded bytes required')
        parts = self._before(request_id,len(payload))
        if type(control) is not bool:
            raise ValueError('boolean control flag required')
        hashed = sha256(payload).digest()
        # C++ owns its copied bytes before returning Accepted. c_char_p retains
        # the source bytes for this call and length is explicit (embedded NUL OK).
        code = self.library.check(self.library.try_append(self.handle,*parts,C.c_char_p(payload),len(payload),int(control)))
        self._accepted(code)
        future = self.loop.create_future()
        self.pending[request_id] = Pending(future,len(payload),hashed)
        self.bytes += len(payload)
        return future

    async def append(self, request_id, payload, *, control=False):
        return await asyncio.shield(self.try_append(request_id,payload,control=control))

    def try_read(self, request_id, size):
        parts = self._before(request_id,size)
        if type(size) is not int or size < 0:
            raise ValueError('bounded read size required')
        destination = C.create_string_buffer(size)
        code = self.library.check(self.library.try_read(self.handle,*parts,destination,size))
        self._accepted(code)
        future = self.loop.create_future()
        self.pending[request_id] = Pending(future,size,None,destination)
        self.bytes += size
        return future

    async def read(self, request_id, size):
        return await asyncio.shield(self.try_read(request_id,size))

    def _complete(self, c):
        key = struct.pack('>QQ',c.id_hi,c.id_lo).hex()
        pending = self.pending.get(key)
        if c.version != 1 or (c.epoch,c.stream) != (self.config.epoch,self.config.stream) or pending is None:
            raise Conflict('completion version/epoch/identity differs')
        if c.outcome != 0:
            error = (CommitUnknown if c.outcome == 3 else Conflict if c.error == 3 else Unavailable)(
                f'native completion outcome={c.outcome} error={c.error}')
            if not pending.future.cancelled():
                pending.future.set_exception(error)
        else:
            result = position(c)
            if c.size != pending.size+176:
                raise Conflict('completion size differs')
            if pending.destination is None:
                if bytes(c.payload_sha256) != pending.checksum:
                    raise Conflict('append completion checksum differs')
            else:
                payload = bytes(pending.destination.raw)
                if sha256(payload).digest() != bytes(c.payload_sha256):
                    raise Conflict('read completion checksum differs')
                result['payload'] = payload
            if not pending.future.cancelled():
                pending.future.set_result(result)
        del self.pending[key]
        self.bytes -= pending.size

    async def _poll(self):
        try:
            while not self.closed or self.pending:
                for _ in range(64):
                    c = Completion()
                    if not self.library.check(self.library.try_poll(self.handle,C.byref(c))):
                        break
                    self._complete(c)
                if self.library.check(self.library.failed(self.handle)):
                    raise CommitUnknown('native writer failed; outstanding requests require reconciliation')
                await asyncio.sleep(0.0005)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.failed = exc
            # Keep borrowed read buffers alive until native I/O is joined.
            for pending in self.pending.values():
                if not pending.future.done():
                    pending.future.set_exception(CommitUnknown('native completion channel failed'))

    def inspect(self, request_id):
        self._own()
        if not self.config.recovery_only or self.closed:
            raise Unavailable('inspection requires offline recovery owner')
        result = Completion()
        found = self.library.check(self.library.inspect(self.handle,*identity(request_id),C.byref(result)))
        return position(result) if found else None

    async def close(self):
        self._own()
        if self.closed:
            return
        self.closed = True
        # Blocking join belongs to the storage management executor. Retain the
        # handle until this completes even when the caller cancels its wait.
        joined = self.loop.create_task(asyncio.to_thread(self.library.close,self.handle))
        cancelled = False
        try:
            while True:
                try:
                    code = await asyncio.shield(joined)
                    break
                except asyncio.CancelledError:
                    # Repeated cancellation must not cancel the executor Future
                    # or free a destination while its native I/O still runs.
                    cancelled = True
        finally:
            if self.poller:
                self.poller.cancel()
                stopped=asyncio.gather(self.poller,return_exceptions=True)
                while True:
                    try:
                        await asyncio.shield(stopped)
                        break
                    except asyncio.CancelledError:cancelled=True
            # Join completed: drain remaining completions on their owner thread.
            try:
                if self.poller and not self.failed:
                    while True:
                        completion = Completion()
                        if not self.library.check(self.library.try_poll(self.handle,C.byref(completion))):
                            break
                        self._complete(completion)
            finally:
                for pending in self.pending.values():
                    if not pending.future.done():
                        pending.future.set_exception(CommitUnknown('unconfirmed request at joined close'))
                self.pending.clear(); self.bytes = 0
                self.library.destroy(self.handle); self.handle = None
        if cancelled:
            raise asyncio.CancelledError
        if code != 1 or self.failed:
            raise CommitUnknown('native close could not confirm all writes')
