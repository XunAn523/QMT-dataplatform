"""Single-writer auxiliary, owned by its anonymous parent pipe and cgroup."""
from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import struct
import sys


class DelegatedOwner:
    def __init__(self,settings):
        self.root=Path(settings['root']).absolute();self.lane='l2';self.parent=settings['parent_pid']
        expected='function-public-gateway-l2_features' if settings['kind']=='gateway-health' else 'realtime-split'
        if self.root.name!=expected or any(p.is_symlink() for p in (self.root,*self.root.parents)):
            raise ValueError('private split root required')
        self.guard()
        if settings['kind']=='exceptions':
            from realtime.async_storage.settings import audit_settings
            self.async_storage_settings=audit_settings(settings,self.root,'l2',component='aux-audit')

    def guard(self):
        if os.name=='nt':
            # A Windows venv redirector may sit between the two interpreters.
            import ctypes
            handle=ctypes.windll.kernel32.OpenProcess(0x1000,False,self.parent)
            if not handle:raise RuntimeError('auxiliary parent fenced')
            try:
                code=ctypes.c_ulong()
                if not ctypes.windll.kernel32.GetExitCodeProcess(handle,ctypes.byref(code)) or code.value!=259:
                    raise RuntimeError('auxiliary parent fenced')
            finally:ctypes.windll.kernel32.CloseHandle(handle)
        elif os.getppid()!=self.parent:raise RuntimeError('auxiliary parent fenced')

    @contextmanager
    def hold(self):
        self.guard();yield


def reject_book_snapshot(body):
    """Status/diagnostic storage must not become a hidden Book checkpoint."""
    pending=[json.loads(body)];visited=0
    while pending:
        value=pending.pop();visited+=1
        if visited>100000:raise ValueError('diagnostic object budget')
        if isinstance(value,dict):
            if isinstance(value.get('bids'),list) and isinstance(value.get('asks'),list):
                raise ValueError('Book persistence is disabled')
            pending.extend(value.values())
        elif isinstance(value,list):pending.extend(value)


def read_exact(stream,size):
    parts=[]
    while size:
        body=stream.read(size)
        if not body:raise EOFError
        parts.append(body);size-=len(body)
    return b''.join(parts)


def write_snapshot(root,name,body):
    path=root/('status-'+name+'.json');tmp=path.with_suffix('.tmp')
    if path.is_symlink() or tmp.is_symlink():raise ValueError('snapshot symlink')
    with tmp.open('wb') as handle:
        handle.write(body);handle.flush();os.fsync(handle.fileno())
    os.replace(tmp,path)


def main():
    owner=settings=storage=log=None
    probe=None;probe_stored=False
    request_hashes={}
    def reply(status='CONFIRMED',*,stage=None,error=None):
        if settings is not None and settings.get('reply_format')=='bounded-json-v1':
            value=dict(status=status)
            value.update(request_hashes)
            if stage:value['stage']=stage
            if error is not None:
                value.update(error_type=type(error).__name__,
                    error_code=getattr(error,'sqlite_errorname',None),
                    sqlite_errorcode=getattr(error,'sqlite_errorcode',None))
                from realtime.async_storage.metadata import Unavailable,Backpressure
                value['retryable']=bool(getattr(error,'retryable',False) or isinstance(error,(Unavailable,Backpressure)))
            else:value['retryable']=stage in ('audit_pending','clickhouse_exception_batch')
            if log is not None:value['audit_store']=log.metrics()
            print(json.dumps(value,ensure_ascii=True,separators=(',',':')),flush=True)
        else:print(status,flush=True)
    try:
        while True:
            try:
                key_size,body_size=struct.unpack('!II',read_exact(sys.stdin.buffer,8))
                if not 0<key_size<=4096 or not 0<body_size<=8*1024*1024:raise ValueError('frame budget')
                key=read_exact(sys.stdin.buffer,key_size).decode('utf-8')
                body=read_exact(sys.stdin.buffer,body_size)
                request_hashes=dict(key_sha256=sha256(key.encode()).hexdigest(),body_sha256=sha256(body).hexdigest())
            except EOFError:return
            try:
                stage='initialization'
                if settings is None:
                    if key!='__init__':raise ValueError('init required')
                    settings=json.loads(body);owner=DelegatedOwner(settings)
                    if settings['kind'] not in ('status','exceptions','gateway-health'):raise ValueError('kind')
                else:
                    owner.guard();kind=settings['kind']
                    stage={'status':'status_snapshot','gateway-health':'gateway_health','exceptions':'journal_record'}[kind]
                    from realtime.split_runtime.aux_snapshot import render
                    body=render(body)
                    if kind=='status':
                        if key not in ('status','__hotpath_tail__'):raise ValueError('status/diagnostic key required')
                        reject_book_snapshot(body)
                        write_snapshot(owner.root,'l2-tail-'+str(owner.parent) if key=='__hotpath_tail__' else 'l2',body)
                    elif kind=='gateway-health':
                        if len(body)>65536:raise ValueError('health response budget')
                        reject_book_snapshot(body)
                        write_snapshot(owner.root,'health',body)
                    else:
                        from realtime.split_runtime.storage import RealtimeStorage
                        from realtime.split_runtime.l2_audit_store import SegmentedL2Log
                        if log is None:
                            from realtime.split_runtime.service import backend
                            log=SegmentedL2Log(owner);storage=RealtimeStorage(backend(settings),owner)
                        value=json.loads(body)
                        if key=='sync' and probe is None:
                            import time
                            at=time.time_ns()
                            probe=dict(day=settings['day'],code='L2_AUDIT_DELIVERY_PROBE',symbol='',
                                aggregate=dict(occurrences=1,first_at_utc_ns=at,last_at_utc_ns=at,
                                    first_details={'parent_pid':settings['parent_pid'],'scope':'SYNTHETIC_AUDIT_ONLY'},
                                    last_details={'parent_pid':settings['parent_pid'],'scope':'SYNTHETIC_AUDIT_ONLY'}))
                        if key=='sync' and not probe_stored:
                            log.record_aggregate('audit-probe:'+str(settings['parent_pid'])+':'+settings['day'],probe,
                                                 allow_covered=True)
                            probe_stored=True
                        if key.startswith('slow:'):
                            # A retry of an already stored event consumes no new
                            # reservation. New events have a persistent daily cap.
                            from realtime.split_runtime.slow_audit_budget import reserve_once
                            identity=sha256(key.encode()).hexdigest()[:32]
                            exists=log.contains(identity)
                            if log.is_cleared(identity):reply();continue
                            if not exists and not reserve_once(owner.root,value['day'],len(body),identity,log=log):
                                reply('UNCERTAIN',stage='slow_audit_budget');continue
                            aggregate=value.get('aggregate',{})
                            if aggregate.get('first_details')==aggregate.get('last_details'):
                                # An immutable slow event has one original, not
                                # two base64 copies that exceed CH readback limits.
                                aggregate['last_details']={'same_as':'first_details'}
                        if key!='sync':log.record_aggregate(key,value,allow_covered=True)
                        rows=log.pending(limit=32)
                        stage='clickhouse_exception_batch'
                        result=storage.write_exception_batch('l2',rows) if rows else 'CONFIRMED'
                        if result=='CONFIRMED':
                            for row in rows:log.confirm(row)
                        if result!='CONFIRMED':
                            reply('UNCERTAIN',stage=stage);continue
                        if log.pending(limit=1):reply('UNCERTAIN',stage='audit_pending');continue
                reply()
            except Exception as error:
                # Never emit configuration, credentials, raw exception strings.
                reply('UNCERTAIN',stage=stage,error=error)
    finally:
        if log is not None:log.close()


if __name__=='__main__':main()
