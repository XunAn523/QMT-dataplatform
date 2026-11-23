"""Owner-only latest staging; no auxiliary lock is taken by an event offer."""
import time
from collections import deque
from realtime.split_runtime.infra import AsyncLatestIO,encode

class OwnerLatestIO:
    def __init__(self,operation,*,max_items=100,max_bytes=8*1024*1024,**options):
        # Split the existing budget, including the inner in-flight reservation.
        self.limit=max_items//2;self.byte_limit=max_bytes//2
        self.io=AsyncLatestIO(operation,max_items=max_items-self.limit,max_bytes=max_bytes-self.byte_limit,
            reserve_inflight=True,**options)
        self.pending={};self.bytes=0;self.coalesced=self.deferred=0
        self._closed_results=deque()
    def attach_activity(self,activity):self.io.attach_activity(activity);return self
    def offer(self,key,value):return self.offer_encoded(key,encode(value))
    def offer_encoded(self,key,body):
        if not isinstance(body,bytes) or not body:raise ValueError('immutable bytes required')
        old=self.pending.get(key);size=self.bytes-(len(old) if old else 0)+len(body)
        if (old is None and len(self.pending)>=self.limit) or size>self.byte_limit:return False
        self.coalesced+=int(old is not None);self.pending[key]=body;self.bytes=size
        return True
    def flush(self,*,limit=4,budget_ns=100_000):
        start=time.monotonic_ns();done=0
        while self.pending and done<limit and time.monotonic_ns()-start<budget_ns:
            key=next(iter(self.pending));body=self.pending[key]
            if not self.io.offer_encoded(key,body,blocking=False):self.deferred+=1;break
            del self.pending[key];self.bytes-=len(body);done+=1
        return done
    def results(self,*,blocking=False,limit=4):
        if limit is not None and (type(limit) is not int or limit<=0):raise ValueError('positive result budget required')
        result=[]
        while self._closed_results and (limit is None or len(result)<limit):result.append(self._closed_results.popleft())
        if limit is not None and len(result)==limit:return result
        self.flush()
        return result+list(self.io.results(blocking=blocking,limit=None if limit is None else limit-len(result)))
    def timing_metrics(self):
        # Diagnostics only; neither writer I/O nor a contended lock is awaited.
        return dict(self.io._timing,failures=self.io.failures,pending_keys=len(self.pending),
            pending_bytes=self.bytes,deferred_total=self.deferred,coalesced_versions=self.coalesced,
            max_staged_items=self.limit,max_staged_bytes=self.byte_limit,scope='async_with_bounded_owner_latest_staging')
    def close(self,timeout=35):
        until=time.monotonic()+timeout
        while True:
            self.flush()
            # Closing is outside the receive path. Free ACK slots before
            # closing the inner writer, otherwise a final pending snapshot can
            # be stranded behind a full result slot. Retain all drained ACKs.
            for result in self.io.results():
                if len(self._closed_results)>=2*(self.limit+self.io._max_items):
                    raise RuntimeError('close ACK retention budget; cleanup forbidden')
                self._closed_results.append(result)
            with self.io._condition:unfinished=bool(self.io._items or self.io._busy)
            if not self.pending and not unfinished:break
            if time.monotonic()>=until:raise RuntimeError('latest staging not drained; cleanup forbidden')
            time.sleep(.001)
        self.io.close(timeout=max(.001,until-time.monotonic()))


class SnapshotLatestIO(OwnerLatestIO):
    """Preserve legacy per-snapshot capacity, accounting for both versions.

    Legacy AsyncLatestIO allowed max_bytes pending plus an uncharged in-flight
    snapshot of that size. This names the same retained-payload ceiling while
    preserving the full single-snapshot allowance. Only one latest key is used.
    """
    def __init__(self,operation,*,max_snapshot_bytes,**options):
        if not 1<=max_snapshot_bytes<=131072:raise ValueError('snapshot byte budget')
        super().__init__(operation,max_items=2,max_bytes=2*max_snapshot_bytes,**options)
