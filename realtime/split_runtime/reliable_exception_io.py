"""L1-only durable exception delivery; bounded retries run outside receive/Bar.

The pending transport table lives in the existing exception DB and survives
daily realtime cleanup. Failure audit rows use the existing review workflow.
"""
from collections import deque
from hashlib import sha256
import json
import errno
import sqlite3
from threading import Event
import time

from realtime.split_runtime.infra import CoalescingExceptionIO,encode
from realtime.split_runtime.io_evidence import FailureObservations,stage_call,IOStageError
from realtime.split_runtime.protocol import day_of
from realtime.split_runtime.storage import ExceptionLog


def retryable(error):
    while isinstance(error,IOStageError) and error.__cause__ is not None:error=error.__cause__
    from realtime.intraday_quote_bars.clickhouse_minute_backend import ClickHouseBackendError
    from realtime.split_runtime.auxiliary_io import RemoteAuxiliaryError
    if isinstance(error,RemoteAuxiliaryError):return error.retryable
    if isinstance(error,ClickHouseBackendError):return error.retryable
    if isinstance(error,(TimeoutError,ConnectionError)):return True
    if isinstance(error,sqlite3.OperationalError):
        code=getattr(error,'sqlite_errorcode',0)&255
        return code in (sqlite3.SQLITE_BUSY,sqlite3.SQLITE_LOCKED,sqlite3.SQLITE_IOERR,sqlite3.SQLITE_FULL)
    if isinstance(error,OSError):return error.errno in (errno.EAGAIN,errno.EINTR,errno.ETIMEDOUT,errno.EIO,errno.ENOSPC)
    return False


class DeliveryJournal:
    def __init__(self,owner,max_items,max_bytes):
        self.log=ExceptionLog(owner,aggregate=True);self.db=self.log.db
        self.max_items,self.max_bytes=max_items,max_bytes
        self.db.execute('CREATE TABLE IF NOT EXISTS delivery_tasks(k TEXT,h TEXT,v BLOB,at_ns INTEGER,PRIMARY KEY(k,h))')
        self.db.execute('CREATE TABLE IF NOT EXISTS delivery_meta(k TEXT PRIMARY KEY,v BLOB)')

    def stage(self,key,body):
        digest=sha256(body).hexdigest()
        old=self.db.execute('SELECT v FROM delivery_tasks WHERE k=? AND h=?',(key,digest)).fetchone()
        if old:
            if old[0]!=body:raise RuntimeError('delivery payload checksum mismatch')
            return
        rows,size=self.db.execute('SELECT count(*),COALESCE(sum(length(v)),0) FROM delivery_tasks').fetchone()
        if rows>=self.max_items or size+len(body)>self.max_bytes:raise RuntimeError('exception delivery journal full')
        self.db.execute('INSERT INTO delivery_tasks VALUES(?,?,?,?)',(key,digest,body,time.time_ns()))

    def pending(self):
        rows=self.db.execute('SELECT k,h,v FROM delivery_tasks ORDER BY at_ns,k,h LIMIT ?',(self.max_items+1,)).fetchall()
        if len(rows)>self.max_items or sum(len(r[2]) for r in rows)>self.max_bytes:
            raise RuntimeError('exception recovery budget exceeded')
        if any(sha256(body).hexdigest()!=digest for _,digest,body in rows):raise RuntimeError('exception recovery checksum mismatch')
        return [(key,body) for key,_,body in rows]

    def confirm(self,key,body):
        self.db.execute('DELETE FROM delivery_tasks WHERE k=? AND h=? AND v=?',(key,sha256(body).hexdigest(),body))

    def history(self):
        row=self.db.execute("SELECT v FROM delivery_meta WHERE k='failure_history'").fetchone()
        return json.loads(row[0]) if row else {}

    def save_history(self,value):
        self.db.execute("INSERT OR REPLACE INTO delivery_meta VALUES('failure_history',?)",(encode(value),))

    def failure(self,key,body,error,attempt,result,provenance):
        self.log.record(day_of(time.time_ns()),'L1_EXCEPTION_DELIVERY_FAILED',details=dict(provenance,
            key_sha256=sha256(key.encode()).hexdigest(),body_sha256=sha256(body).hexdigest(),attempt=attempt,
            result=result,stage=getattr(error,'stage','operation'),
            error_type=getattr(error,'error_type',type(error).__name__) if error else None))

    def metrics(self):
        count,size=self.db.execute('SELECT count(*),COALESCE(sum(length(v)),0) FROM delivery_tasks').fetchone()
        pending=self.db.execute('SELECT count(*) FROM incidents WHERE synced=0').fetchone()[0]
        return dict(pending_rows=count,pending_bytes=size,local_audit_pending=pending)

    def close(self):self.log.close()


class ReliableExceptionIO(CoalescingExceptionIO):
    def __init__(self,operation,*,owner,max_items=4096,max_bytes=8*1024*1024,
                 backoff=(.25,1,3),finalizer=None,failure_observer=None,
                 journal_factory=DeliveryJournal,decode_body=json.loads,**coalescing_options):
        if len(backoff)>3 or any(not 0<=n<=3 for n in backoff):raise ValueError('bounded exception retry policy')
        self.owner=owner;self.delegate=operation;self.backoff=tuple(backoff)
        self.journal_factory,self.decode_body=journal_factory,decode_body
        self.failure_evidence=failure_observer or FailureObservations(max_versions=max_items)
        self._journal=None;self._ready=Event();self._startup_error=None
        self._delivery={};self._history_revision=-1;self._volatile={}
        self._sync_confirmed_at=None
        super().__init__(self._execute, max_items=max_items,max_bytes=max_bytes,encoded_operation=True,
            reserve_inflight=True,finalizer=finalizer,**coalescing_options)
        if not self._ready.wait(5):raise RuntimeError('exception journal startup timed out')
        if self._startup_error is not None:raise RuntimeError('exception journal startup failed') from self._startup_error

    def _run(self):
        try:
            self._journal=self.journal_factory(self.owner,self._max_items,self._max_bytes)
            pending=deque(self._journal.pending())
            self.failure_evidence.restore(self._journal.history(),pending)
            with self._condition:
                self._recovery_items=len(pending);self._recovery_bytes=sum(len(b) for _,b in pending)
            self._refresh();self._ready.set()
            while pending:
                with self._condition:
                    self._condition.wait_for(lambda:len(self._results)<self._max_items or self._closing)
                    if self._closing:break  # Remaining versions stay durably pending.
                    key,body=pending.popleft()
                    self._recovery_items-=1;self._recovery_bytes-=len(body)
                    self._busy=True;self._inflight_bytes=len(body)
                result=self._execute(key,body)
                digest=sha256(body).hexdigest()
                with self._condition:
                    self._results.append((key,digest,result))
                    self._busy=False;self._inflight_bytes=0;self._condition.notify_all()
            with self._condition:self._recovery_items=self._recovery_bytes=0
            super()._run()
        except Exception as error:
            if not self._ready.is_set():self._startup_error=error;self._ready.set()
            else:
                with self._condition:self._delivery=dict(self._delivery,worker_failed=True,error_type=type(error).__name__)
        finally:
            if self._journal is not None:self._journal.close()

    def _refresh(self):
        value=self._journal.metrics()
        with self._condition:
            self._delivery=dict(value,volatile_unpersisted_rows=len(self._volatile),
                attempts_per_task_max=len(self.backoff)+1,worker_failed=False,
                sync_confirmed_at_utc_ns=self._sync_confirmed_at,observed_at_utc_ns=time.time_ns())

    def _save_history(self):
        if self.failure_evidence.revision!=self._history_revision:
            self._journal.save_history(self.failure_evidence.snapshot())
            self._history_revision=self.failure_evidence.revision

    def _execute(self,key,body):
        staged=key=='sync';result='UNCERTAIN';error=None
        for attempt in range(len(self.backoff)+1):
            try:
                if not staged:
                    stage_call('delivery_stage',self._journal.stage,key,body);staged=True
                value=stage_call('delivery_decode',self.decode_body,body)
                result=self.delegate(key,value);error=None
                if result=='CONFIRMED':
                    if key!='sync':stage_call('delivery_ack',self._journal.confirm,key,body)
                    else:self._sync_confirmed_at=time.time_ns()
                    self.failure_evidence.observe(key,body,result)
                    self._save_history();self._refresh()
                    return result
            except Exception as caught:
                error=caught;result='UNCERTAIN'
                with self._condition:self.failures+=1
            self.failure_evidence.observe(key,body,result,error)
            try:
                self._journal.failure(key,body,error,attempt+1,result,self.failure_evidence.snapshot()['last_failure'])
                self._save_history()
            except Exception as journal_error:
                self.failure_evidence.observe(key,body,'UNCERTAIN',IOStageError('failure_evidence_journal',journal_error))
            if (result not in ('UNCERTAIN','RETRY') or attempt==len(self.backoff)
                    or error is not None and not retryable(error)):break
            with self._condition:
                if not self._closing:self._condition.wait_for(lambda:self._closing,timeout=self.backoff[attempt])
        if not staged:
            # Disk failure prevents a durable handoff. Keep the original bytes,
            # fail readiness and forbid a clean shutdown claim.
            with self._condition:
                token=key,sha256(body).hexdigest()
                if token not in self._volatile:
                    self._volatile[token]=body
                    self._retained_bytes+=len(body);self._retained_items+=1
        try:self._refresh()
        except Exception:
            with self._condition:self._delivery=dict(self._delivery,worker_failed=True)
        return result

    def metrics(self,*,blocking=True):
        value=super().metrics(blocking=blocking)
        # The worker replaces this dictionary atomically; it never mutates a
        # published delivery view. No I/O lock is needed to copy that version.
        value['delivery']=dict(self._delivery)
        value['worker_alive']=self._thread.is_alive()
        value['failure_evidence']=self.failure_evidence.snapshot(blocking=blocking)
        return value

    def close(self,timeout=35):
        super().close(timeout)
        if self._volatile:raise RuntimeError('exception originals are not durably retained')
        if self._delivery.get('worker_failed'):raise RuntimeError('exception worker stopped with an unverified failure')
