"""Opt-in fixed-size timing side channel; never changes a market frame.

One writer per immutable producer boot. Create/map/prefault only at startup.
Linux deployment must use a private tmpfs directory, never WAL storage. This
implementation uses NONBLOCKING shared/exclusive flock, not assumptions about
atomic Python/mmap stores. Contention loses timing evidence, never waits for a
reader or market consumer. A missing/torn/overwritten slot is NOT
an inferred timestamp. Readers always validate actual adopted producer identity.
"""
from __future__ import annotations

import hashlib
import json
import mmap
import os
from pathlib import Path
import platform
import stat
from struct import Struct

_HEADER_SIZE=4096
_SLOT=Struct("<QQQ32sQ")  # begin commit, output sequence, T0, trigger digest, end commit
_Q=Struct("<Q")
_VERSION="l2-timing-ring.v1"


def _digest(trigger):
    if not isinstance(trigger,str) or not 1 <= len(trigger) <= 256:
        raise ValueError("timing_trigger_identity")
    return hashlib.sha256(trigger.encode("utf-8")).digest()


class TimingRing:
    def __init__(self,path,*,identity,capacity=4096,writer=False):
        if os.name != "posix" or platform.machine().lower() not in ("amd64","x86_64"):
            raise ValueError("timing_ring_unqualified_architecture")
        import fcntl
        self._fcntl=fcntl
        if (type(capacity) is not int or not 2 <= capacity <= 65536
                or set(identity) != {"boot_id","producer_replica_id","producer_boot_epoch","release"}
                or any(not isinstance(v,str) or not 1 <= len(v) <= 128 for v in identity.values())
                or len(identity["release"]) != 40): raise ValueError("timing_ring_identity_bounds")
        self.identity=dict(identity)
        self.capacity,self.writer=capacity,writer
        self.path=Path(path)
        self.writes=self.write_failures=self.misses=0
        self._last_sequence=0
        size=_HEADER_SIZE+capacity*_SLOT.size
        descriptor=None
        try:
            flags=(os.O_RDWR|os.O_CREAT|os.O_EXCL) if writer else os.O_RDONLY
            flags |= getattr(os,"O_BINARY",0)|getattr(os,"O_NOFOLLOW",0)
            descriptor=os.open(self.path,flags,0o600)
            if not stat.S_ISREG(os.fstat(descriptor).st_mode): raise ValueError("timing_ring_not_regular")
            if writer:
                os.ftruncate(descriptor,size)
            elif os.fstat(descriptor).st_size != size:
                raise ValueError("timing_ring_size")
            self._map=mmap.mmap(descriptor,size,access=mmap.ACCESS_WRITE if writer else mmap.ACCESS_READ)
            if writer:
                # Prefault every page before the hot loop, then seal header.
                for offset in range(0,size,4096): self._map[offset:offset+1]=b"\0"
                header=json.dumps(dict(schema=_VERSION,capacity=capacity,**identity),sort_keys=True).encode()
                self._map[:len(header)]=header
            else:
                header=bytes(self._map[:_HEADER_SIZE]).split(b"\0",1)[0]
                if json.loads(header) != dict(schema=_VERSION,capacity=capacity,**identity):
                    raise ValueError("timing_ring_producer_boot_release_mismatch")
            self._fd=descriptor
            descriptor=None
        except Exception:
            if hasattr(self,"_map"): self._map.close()
            raise
        finally:
            if descriptor is not None: os.close(descriptor)

    def record(self,sequence,t0,trigger):
        """Before actual PUB. NONBLOCKING lock; no retry, flush or growth."""
        locked=False
        try:
            if (not self.writer or type(sequence) is not int or not self._last_sequence < sequence < 2**64
                    or type(t0) is not int or not 0 < t0 < 2**64):
                raise ValueError("timing_ring_invalid_write")
            digest=_digest(trigger)
            self._fcntl.flock(self._fd,self._fcntl.LOCK_EX|self._fcntl.LOCK_NB)
            locked=True
            offset=_HEADER_SIZE+(sequence%self.capacity)*_SLOT.size
            # Invalidate before touching a reused slot; commit last. Readers
            # re-read the begin word and reject any inconsistent generation.
            _Q.pack_into(self._map,offset,0)
            _SLOT.pack_into(self._map,offset,0,sequence,t0,digest,sequence)
            _Q.pack_into(self._map,offset,sequence)
            self._last_sequence=sequence
            self.writes+=1
            return True
        except (OSError,ValueError,TypeError,OverflowError,BufferError):
            self.write_failures+=1
            return False
        finally:
            if locked: self._fcntl.flock(self._fd,self._fcntl.LOCK_UN)

    def lookup(self,sequence,trigger):
        locked=False
        try:
            if type(sequence) is not int or not 0 < sequence < 2**64:
                raise ValueError("timing_ring_invalid_read")
            self._fcntl.flock(self._fd,self._fcntl.LOCK_SH|self._fcntl.LOCK_NB)
            locked=True
            offset=_HEADER_SIZE+(sequence%self.capacity)*_SLOT.size
            first=_Q.unpack_from(self._map,offset)[0]
            begin,seq,t0,digest,end=_SLOT.unpack_from(self._map,offset)
            last=_Q.unpack_from(self._map,offset)[0]
            if (first == begin == seq == end == last == sequence and t0 > 0
                    and digest == _digest(trigger)):
                return t0
        except (OSError,ValueError,TypeError,OverflowError,BufferError):
            pass
        finally:
            if locked: self._fcntl.flock(self._fd,self._fcntl.LOCK_UN)
        self.misses+=1
        return None

    def close(self):
        self._map.close()  # Does not unlink or overwrite evidence.
        os.close(self._fd)

    def __enter__(self): return self
    def __exit__(self,*args): self.close()
