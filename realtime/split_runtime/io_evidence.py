"""Bounded safe failure identities; current recovery never erases history."""
from collections import deque
from hashlib import sha256
from threading import Lock
import time
import os
from uuid import uuid4
from realtime.split_runtime.hotpath import BOOT_ID


class IOStageError(RuntimeError):
    def __init__(self,stage,error):
        self.stage=stage
        self.error_type=getattr(error,'error_type',type(error).__name__)[:80]
        self.error_module=getattr(error,'error_module',type(error).__module__)[:120]
        errno=getattr(error,'errno',None)
        self.errno=errno if type(errno) is int else None
        super().__init__('I/O stage failed: '+stage)


def stage_call(stage,operation,*args,**kwargs):
    try:return operation(*args,**kwargs)
    except IOStageError:raise
    except Exception as error:raise IOStageError(stage,error) from error


class FailureObservations:
    def __init__(self,*,max_versions=4096,max_records=8,latest_state_keys=()):
        if not 1<=max_versions<=4096 or not 1<=max_records<=32:raise ValueError('failure evidence budget')
        self.lock=Lock();self.max_versions=max_versions
        self.unresolved={};self.records=deque(maxlen=max_records)
        self.failures=self.recovered=self.omitted=0
        self.revision=0
        self.first=self.last=None
        self.latest_state_keys=frozenset(latest_state_keys)
        self.instance_id=uuid4().hex
        self._last_snapshot={}

    def observe(self,key,body,result,error=None):
        token=sha256(key.encode()).hexdigest(),sha256(body).hexdigest()
        with self.lock:
            if result=='CONFIRMED':
                recovered=([k for k in self.unresolved if k[0]==token[0]]
                    if key in self.latest_state_keys else [token] if token in self.unresolved else [])
                for old in recovered:del self.unresolved[old]
                if recovered:self.recovered+=len(recovered);self.revision+=1
                return
            self.failures+=1
            self.revision+=1
            prefix=key.split(':',1)[0]
            row=dict(key_sha256=token[0],body_sha256=token[1],
                pid=os.getpid(),boot_id=BOOT_ID,release=os.environ.get('DATA_PLATFORM_RELEASE','UNVERIFIED'),
                io_instance_id=self.instance_id,
                task_kind=prefix if prefix in ('exception','loss','sync','l1','l1-epoch') else 'task',
                at_utc_ns=time.time_ns(),at_mono_ns=time.monotonic_ns(),result=result,
                stage=getattr(error,'stage','operation_or_decode'),
                error_type=getattr(error,'error_type',type(error).__name__) if error is not None else None,
                error_module=getattr(error,'error_module',type(error).__module__) if error is not None else None,
                errno=getattr(error,'errno',None) if type(getattr(error,'errno',None)) is int else None)
            if token in self.unresolved or len(self.unresolved)<self.max_versions:self.unresolved[token]=row
            else:self.omitted+=1
            self.first=self.first or row;self.last=row;self.records.append(row)

    def snapshot(self,*,blocking=True):
        if not self.lock.acquire(blocking=blocking):
            return dict(self._last_snapshot,snapshot_contended=True,snapshot_consistent=False,current_healthy=False)
        try:
            value=dict(revision=self.revision,failure_attempts_total=self.failures,recovered_versions_total=self.recovered,
                unresolved_versions=len(self.unresolved),identity_omitted_total=self.omitted,
                current_healthy=not self.unresolved and not self.omitted,
                first_failure=self.first,last_failure=self.last,recent_failures=list(self.records),
                scope='exact_key_and_body_hash_ACK; historical_failures_retained; exception_text_redacted')
            self._last_snapshot=value
            return dict(value,snapshot_contended=False,snapshot_consistent=True)
        finally:self.lock.release()

    def restore(self,history,pending):
        with self.lock:
            self.failures=history.get('failure_attempts_total',0)
            self.recovered=history.get('recovered_versions_total',0)
            self.omitted=history.get('identity_omitted_total',0)
            self.first=history.get('first_failure');self.last=history.get('last_failure')
            self.revision=history.get('revision',0)
            self.records.extend(history.get('recent_failures',()))
            for key,body in pending:
                token=sha256(key.encode()).hexdigest(),sha256(body).hexdigest()
                self.unresolved[token]=dict(stage='recovered_pending',key_sha256=token[0],body_sha256=token[1])
