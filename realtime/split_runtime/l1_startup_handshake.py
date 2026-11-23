"""Bounded L1 bootstrap and authenticated forward-only runtime handover.

Raw delivery never authorizes an epoch. Keep a small FIFO only until the first
verified control heartbeat; all forwarding still passes the live epoch fence.
No SDK, socket, disk, network call or shared-source behavior is changed here.
"""
from collections import deque
from dataclasses import dataclass
import time


@dataclass(slots=True)
class _Pending:
    message: object
    fact: object
    received_wall_ns: int
    queued_mono_ns: int
    size: int


class L1StartupHandshake:
    def __init__(self, fence, controls, *, forward, reject, clock=time.monotonic_ns,
                 max_items=256, max_bytes=1024*1024, timeout_ns=3_000_000_000,
                 expected_manifest_sha256=None):
        if (type(max_items) is not int or not 1<=max_items<=4096
                or type(max_bytes) is not int or not 1<=max_bytes<=16*1024*1024
                or type(timeout_ns) is not int or not 0<timeout_ns<=3_000_000_000):
            raise ValueError('bounded startup handshake limits required')
        self.fence,self.controls,self.forward,self.reject=fence,controls,forward,reject
        self.clock,self.max_items,self.max_bytes,self.timeout_ns=clock,max_items,max_bytes,timeout_ns
        self._queue=deque();self._bytes=0;self._deadline=None
        self._bootstrap=True;self._verified=False;self._closed=False
        self.expected_manifest_sha256=expected_manifest_sha256
        self._candidate=None;self._attempted_generation=0
        self._stats=dict(buffered_total=0,released_total=0,startup_dropped_total=0,
            runtime_rejected_total=0,timeout_total=0,overflow_total=0,
            peak_items=0,peak_bytes=0,max_wait_ns=0,handover_started_total=0)

    @property
    def buffering(self):
        return self._bootstrap or bool(self._queue)

    def discard_pending(self):
        dropped=len(self._queue)
        self._queue.clear();self._bytes=0;self._deadline=None;self._candidate=None
        self._stats['maintenance_dropped_total']=self._stats.get('maintenance_dropped_total',0)+dropped
        return dropped

    def _can_wait(self,now):
        return (self._bootstrap and self.controls.messages_total==0 and self.controls.invalidations==0
            and self.fence.diagnostics(now_ns=now)['reason']=='NO_HEARTBEAT')

    def _start_handover(self,fact,now):
        state=self.fence.diagnostics(now_ns=now)
        generation=getattr(fact,'source_generation',0)
        if (not self._verified or self._queue or getattr(self.controls,'_failed',False)
                or state['reason'] not in ('DISCONNECTED','HEARTBEAT_TIMEOUT')
                or type(generation) is not int
                or generation<=max(state['source_generation'],self._attempted_generation)
                or not self.expected_manifest_sha256
                or getattr(fact,'metadata',{}).get('subscription_config_hash')!=self.expected_manifest_sha256):
            return False
        self._candidate=(fact.source_session_id,generation)
        self._attempted_generation=generation
        self._stats['handover_started_total']+=1
        return True

    def _reject(self,item,reason,*,startup):
        self._stats['startup_dropped_total' if startup else 'runtime_rejected_total']+=1
        self.reject(item.message,item.fact,item.received_wall_ns,reason,
                    max(0,self.clock()-item.queued_mono_ns))

    def _discard(self,reason):
        self._bootstrap=False
        while self._queue:
            item=self._queue.popleft();self._bytes-=item.size
            self._reject(item,reason,startup=True)
        self._deadline=None
        self._candidate=None

    def _deliver(self,item,*,buffered):
        now=self.clock()
        if not (self.controls.manifest_verified and self.fence.allows_epoch(
                session_id=item.fact.source_session_id,generation=item.fact.source_generation,now_ns=now)):
            self._reject(item,'SOURCE_EPOCH_NOT_CURRENT',startup=buffered)
            return False
        self.forward(item.message,item.fact,item.received_wall_ns)
        if buffered:
            self._stats['released_total']+=1
            self._stats['max_wait_ns']=max(self._stats['max_wait_ns'],max(0,now-item.queued_mono_ns))
        return True

    def pump(self):
        if self._closed:return
        if not self._bootstrap and not self._queue:return
        now=self.clock()
        # Exactly the deadline is too late. A late heartbeat cannot legitimize
        # expired inputs or silently restart the bootstrap grace period.
        if self._queue and now>=self._deadline:
            self._stats['timeout_total']+=1;self._discard('HANDSHAKE_TIMEOUT');return
        ready=self.controls.manifest_verified and self.fence.transport_available(now_ns=now)
        if not ready:
            if self._candidate is not None and not getattr(self.controls,'_failed',False):
                state=self.fence.diagnostics(now_ns=now)
                if state['reason'] in ('DISCONNECTED','HEARTBEAT_TIMEOUT'):return
            if not self._can_wait(now):self._discard('HANDSHAKE_CONTROL_INVALIDATED')
            return
        if self._candidate is not None and not self.fence.allows_epoch(
                session_id=self._candidate[0],generation=self._candidate[1],now_ns=now):
            self._discard('HANDSHAKE_CANDIDATE_CONFLICT');return
        self._bootstrap=False;self._verified=True
        # A bounded drain keeps control pumping and public status responsive.
        began=now;count=0
        while self._queue and count<16 and self.clock()-began<5_000_000:
            if self.clock()>=self._deadline:
                self._stats['timeout_total']+=1;self._discard('HANDSHAKE_TIMEOUT');break
            item=self._queue.popleft();self._bytes-=item.size
            self._deliver(item,buffered=True);count+=1
        if not self._queue:self._deadline=None;self._candidate=None

    def receive(self,message,fact,received_wall_ns,*,size):
        if self._closed:raise RuntimeError('startup handshake closed')
        if type(size) is not int or size<=0:raise ValueError('serialized footprint required')
        self.pump();now=self.clock()
        # The first runtime candidate must obey the same byte bound even when
        # its caller used the stable (not-yet-buffering) footprint fast path.
        size=max(size,2*len(getattr(fact,'raw_payload',b'')))
        item=_Pending(message,fact,received_wall_ns,now,size)
        if self._candidate is not None and (fact.source_session_id,fact.source_generation)!=self._candidate:
            self._reject(item,'HANDSHAKE_CANDIDATE_CONFLICT',startup=False);return False
        if self._queue or self._can_wait(now) or self._start_handover(fact,now):
            if len(self._queue)>=self.max_items or self._bytes+size>self.max_bytes:
                self._stats['overflow_total']+=1
                self._discard('HANDSHAKE_OVERFLOW');self._reject(item,'HANDSHAKE_OVERFLOW',startup=True)
                return False
            self._deadline=self._deadline if self._deadline is not None else now+self.timeout_ns
            self._queue.append(item);self._bytes+=size;self._stats['buffered_total']+=1
            self._stats['peak_items']=max(self._stats['peak_items'],len(self._queue))
            self._stats['peak_bytes']=max(self._stats['peak_bytes'],self._bytes)
            return True
        return self._deliver(item,buffered=False)

    def metrics(self):
        return dict(self._stats,pending_items=len(self._queue),pending_bytes=self._bytes,
            oldest_age_ns=max(0,self.clock()-self._queue[0].queued_mono_ns) if self._queue else 0,
            initial_control_verified=self._verified,bootstrap_open=self._bootstrap,
            handover_candidate=self._candidate)

    def close(self):
        if not self._closed:
            self._discard('HANDSHAKE_STOPPED');self._closed=True
