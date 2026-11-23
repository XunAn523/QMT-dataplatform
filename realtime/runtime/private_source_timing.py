"""Bounded, optional tmpfs timing ring; never changes an original feed frame.

One source publisher writes, L2 only reads. No SDK, socket, payload, flush or
retry is used. Seqlock+session+generation+sequence+boot reject torn/stale slots.
Diagnostics fail open for business and report every unavailable observation.
"""
from hashlib import sha256
import mmap
import os
from pathlib import Path
import stat
from struct import Struct
from threading import local
import time
from uuid import UUID

ENV='DATA_PLATFORM_PRIVATE_SOURCE_TIMING'
MAGIC=b'QMTTM001'
SLOTS=8192
HEADER_BYTES=128
SLOT_BYTES=128
SIZE=HEADER_BYTES+SLOTS*SLOT_BYTES
HEADER=Struct('<8s16sQ20sQQ')
ROW=Struct('<QQ16s'+11*'Q')
GUARD=Struct('<Q')
_context=local()
_armed=False


def set_context(sequence,callback,enqueue,dequeue):
    if _armed:_context.value=(sequence,callback,enqueue,dequeue)


def clear_context():
    if _armed:_context.value=None


def enabled():return _armed


def _boot():
    return UUID(Path('/proc/sys/kernel/random/boot_id').read_text().strip()).bytes


def _map(path,write):
    flags=(os.O_RDWR if write else os.O_RDONLY)|getattr(os,'O_NOFOLLOW',0)
    fd=os.open(path,flags)
    try:
        info=os.fstat(fd)
        if write and stat.S_ISREG(info.st_mode) and info.st_size==0:
            # systemd-tmpfiles creates only this dedicated empty file at boot.
            os.ftruncate(fd,SIZE);info=os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size!=SIZE:raise ValueError('fixed timing ring required')
        return mmap.mmap(fd,SIZE,access=mmap.ACCESS_WRITE if write else mmap.ACCESS_READ)
    finally:os.close(fd)


def from_environment():
    path=os.environ.get(ENV)
    if not path:return None
    if str(Path(path).parent)!='/run/data-platform-realtime/private-latency':
        raise ValueError('private tmpfs timing path required')
    return SourceTimingWriter(path,boot=_boot(),release=os.environ.get('DATA_PLATFORM_RELEASE',''))


class SourceTimingWriter:
    def __init__(self,path,*,boot,release):
        global _armed
        if len(boot)!=16 or len(release)!=40:raise ValueError('exact source boot/release required')
        self.map=_map(path,True);self.boot=boot;self.release=bytes.fromhex(release)
        self.written=self.failures=0
        # Preparation only: fault in this fixed tmpfs region before SDK startup.
        self.map[:]=bytes(SIZE);self._header();_armed=True

    def _header(self):
        HEADER.pack_into(self.map,0,MAGIC,self.boot,os.getpid(),self.release,self.written,self.failures)

    def note_failure(self):
        self.failures+=1
        try:self._header()
        except Exception:pass

    def begin(self,fact,encode_started,send_started,cpu_started,cpu_encoded):
        try:
            context=getattr(_context,'value',None)
            if context is None or context[0]!=fact.source_sequence:raise ValueError('source context missing')
            _,callback,enqueue,dequeue=context
            if not 0<callback<=enqueue<=dequeue<=encode_started<=send_started:
                raise ValueError('source boundary order')
            self.written+=1;guard=self.written*2
            offset=HEADER_BYTES+(fact.source_sequence%SLOTS)*SLOT_BYTES
            row=[guard,fact.source_sequence,sha256(fact.source_session_id.encode()).digest()[:16],
                fact.source_generation,callback,enqueue,dequeue,encode_started,send_started,0,
                cpu_started,cpu_encoded,0,0]
            self._put(offset,row);self._header()
            return offset,row
        except Exception:
            self.note_failure();return None

    def _put(self,offset,row):
        GUARD.pack_into(self.map,offset,row[0]|1)
        # Keep guard odd throughout the write; only the final store commits it.
        ROW.pack_into(self.map,offset,row[0]|1,*row[1:])
        GUARD.pack_into(self.map,offset,row[0])

    def finish(self,ticket,finished,cpu_finished,success):
        if ticket is None:return
        try:
            offset,row=ticket;row[9]=finished;row[12]=cpu_finished;row[13]=int(bool(success))
            self._put(offset,row)
        except Exception:
            self.note_failure()

    def close(self):self.map.close()


class SourceTimingReader:
    def __init__(self,path,*,boot):
        # The SDK owner may start later than this reader after a machine reboot.
        # Opening this diagnostic must not impose an L2 startup dependency.
        self.path=path;self.map=None;self.boot=boot
        self.reads=self.missing=self.inflight=self.invalid=0
        self.open_failures=0

    def read(self,fact):
        self.reads+=1
        try:
            if self.map is None:
                try:self.map=_map(self.path,False)
                except (OSError,ValueError):
                    self.open_failures+=1;self.missing+=1;return None
            magic,boot,pid,release,written,failures=HEADER.unpack_from(self.map)
            if magic!=MAGIC or boot!=self.boot:raise ValueError('timing boot mismatch')
            offset=HEADER_BYTES+(fact.source_sequence%SLOTS)*SLOT_BYTES
            first=GUARD.unpack_from(self.map,offset)[0]
            if not first or first&1:self.missing+=1;return None
            row=ROW.unpack_from(self.map,offset)
            if first!=GUARD.unpack_from(self.map,offset)[0] or first!=row[0]:
                self.missing+=1;return None
            if (row[1]!=fact.source_sequence or row[2]!=sha256(fact.source_session_id.encode()).digest()[:16]
                    or row[3]!=fact.source_generation):self.missing+=1;return None
            callback,enqueue,dequeue,encoding,sending,finished=row[4:10]
            if not 0<callback<=enqueue<=dequeue<=encoding<=sending:
                raise ValueError('timing boundary order')
            if finished==0:self.inflight+=1
            elif finished<sending:raise ValueError('timing send boundary order')
            return dict(source_pid=pid,source_release=release.hex(),source_writes=written,
                source_diagnostic_failures=failures,callback_mono_ns=callback,enqueue_mono_ns=enqueue,
                dequeue_mono_ns=dequeue,encode_started_mono_ns=encoding,send_started_mono_ns=sending,
                send_finished_mono_ns=finished or None,source_encode_cpu_ns=row[11]-row[10],
                source_send_cpu_ns=row[12]-row[11] if finished else None,send_success=bool(row[13]) if finished else None)
        except Exception:self.invalid+=1;return None

    def metrics(self):
        return dict(reads=self.reads,missing_or_overwritten=self.missing,inflight_send=self.inflight,
            invalid=self.invalid,open_failures=self.open_failures,slots=SLOTS,bytes=SIZE,
            scope='same_boot_session_generation_sequence; tmpfs_not_market_WAL')

    def close(self):
        if self.map is not None:self.map.close()
