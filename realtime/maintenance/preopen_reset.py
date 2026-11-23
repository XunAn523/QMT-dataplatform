"""08:50 Asia/Shanghai reset clock for explicitly owned realtime caches.

This is an in-process lifecycle boundary, not a source/SDK restart or a market
readiness gate. A missed window is reported without deleting live-session data.
"""
import json
import os
from pathlib import Path
import time
from uuid import uuid4

from realtime.split_runtime.protocol import day_of,timestamp

POLICY='0850-v1'
ENV='DATA_PLATFORM_PREOPEN_RESET'


def enabled():
    value=os.environ.get(ENV,'disabled')
    if value not in ('disabled',POLICY):raise ValueError('invalid preopen reset policy')
    return value==POLICY


class PreopenReset:
    def __init__(self,scope,*,active=None,journal=None,mono_clock=time.monotonic_ns):
        if scope not in ('l1','l1-worker','l2','gateway','raw-l1','raw-l2','l1_features','l2_features'):
            raise ValueError('explicit realtime reset scope required')
        self.active=enabled() if active is None else active
        if type(self.active) is not bool:raise ValueError('explicit reset policy required')
        self.scope,self.journal=scope,None if journal is None else Path(journal)
        self._day=None;self._next_day=0;self._cutoff=0;self._deadline=0
        self._attempted=None
        self._mono_clock=mono_clock;self._mono_cutoff=None;self._triggered=False
        self.status=dict(enabled=self.active,scope=scope,policy=POLICY,phase='WAITING',stale_inputs=0)

    def cutoff(self,now_ns):
        if not self.active:return 0
        if self._day is None or now_ns>=self._next_day:
            from datetime import date,timedelta
            self._day=day_of(now_ns)
            previous={k:self.status[k] for k in ('day','phase','error_type') if k in self.status}
            self.status=dict(enabled=self.active,scope=self.scope,policy=POLICY,day=self._day,
                             phase='WAITING',stale_inputs=self.status['stale_inputs'])
            if previous:self.status['previous_result']=previous
            self._next_day=timestamp((date.fromisoformat(self._day)+timedelta(days=1)).isoformat(),0)
            self._cutoff=timestamp(self._day,8,50);self._deadline=timestamp(self._day,9,15)
            self._triggered=False;self._mono_cutoff=None
        if now_ns>=self._cutoff and not self._triggered:
            self._triggered=True;self._mono_cutoff=self._mono_clock()
        return self._cutoff if self._triggered else 0

    def _write(self):
        if self.journal is None:return
        path=self.journal
        if (not path.is_absolute() or path.is_symlink() or any(p.is_symlink() for p in path.parents)
                or not path.parent.is_dir()):raise ValueError('private existing reset receipt path required')
        temp=path.with_name('.'+path.name+'.'+str(os.getpid())+'.'+uuid4().hex)
        fd=os.open(temp,os.O_WRONLY|os.O_CREAT|os.O_EXCL|getattr(os,'O_NOFOLLOW',0),0o600)
        try:
            with os.fdopen(fd,'w',encoding='utf-8') as target:
                json.dump(self.status,target,sort_keys=True);target.flush();os.fsync(target.fileno())
            os.replace(temp,path)
        finally:temp.unlink(missing_ok=True)
        if self.status.get('phase')=='FAILED':
            failure=path.with_name(path.stem+'.failure-'+self.status['day']+'.json')
            try:
                fd=os.open(failure,os.O_WRONLY|os.O_CREAT|os.O_EXCL|getattr(os,'O_NOFOLLOW',0),0o600)
            except FileExistsError:return
            with os.fdopen(fd,'w',encoding='utf-8') as target:
                json.dump(self.status,target,sort_keys=True);target.flush();os.fsync(target.fileno())

    def run(self,now_ns,action):
        cutoff=self.cutoff(now_ns)
        if not cutoff or now_ns<cutoff or self._attempted==self._day:return False
        self._attempted=self._day
        self.status.update(day=self._day,cutoff_ns=cutoff,pid=os.getpid(),at_ns=now_ns)
        if self.journal is not None and self.journal.exists():
            try:
                saved=json.loads(self.journal.read_text(encoding='utf-8'))
                if (saved.get('policy')==POLICY and saved.get('scope')==self.scope
                        and saved.get('day')==self._day and saved.get('phase') in ('DONE','FAILED','STARTED')):
                    phase='DONE' if saved['phase']=='DONE' else 'FAILED'
                    self.status.update(phase=phase,previous_pid=saved.get('pid'),cold_start=True)
                    if phase=='FAILED':
                        self.status['error_type']=saved.get('error_type','InterruptedReset')
                        self._write()
                    return False
            except (OSError,ValueError):pass
        if now_ns>=self._deadline:
            self.status['phase']='MISSED'
            try:self._write()
            except Exception as error:self.status['receipt_error_type']=type(error).__name__
            return False
        self.status['phase']='STARTED'
        try:
            self._write()
            details=action(cutoff) or {}
            self.status.update(phase='DONE',details=details,completed_at_ns=time.time_ns())
            self._write()
            return True
        except Exception as error:
            self.status.update(phase='FAILED',error_type=type(error).__name__)
            try:self._write()
            except Exception as receipt_error:self.status['receipt_error_type']=type(receipt_error).__name__
            return False

    def allow_raw(self,raw,now_ns):
        cutoff=self.cutoff(now_ns)
        # This is a local cache-generation barrier, never a market source-time
        # admission test. Trusted local SDK monotonic receipt survives wall-clock
        # offsets; missing/foreign-clock evidence cannot refill an emptied pool.
        received=getattr(raw,'metadata',{}).get('received_at_mono_ns')
        allowed=not cutoff or (type(received) is int and self._mono_cutoff<=received<=self._mono_clock())
        if not allowed:self.status['stale_inputs']+=1
        return allowed

    def allow_publication(self,value,now_ns):
        if not self.active:return True
        allowed=value.get('cache_reset_epoch_ns')==self.cutoff(now_ns)
        if not allowed:self.status['stale_inputs']+=1
        return allowed

    def tag(self,value,epoch):
        return dict(value,cache_reset_epoch_ns=epoch) if self.active else value


def verified_status(status,now_ns,*,required=False):
    if not required and not status.get('enabled'):return None
    day=day_of(now_ns)
    if now_ns<timestamp(day,8,50):return None
    if status.get('phase')!='FAILED' and now_ns<timestamp(day,8,51):return None
    return (status.get('enabled') is True and status.get('day')==day and status.get('phase')=='DONE'
            and status.get('cutoff_ns')==timestamp(day,8,50))
