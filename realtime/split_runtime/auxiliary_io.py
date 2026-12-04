"""Private bounded RPC to an SDK-free auxiliary process; not a market bus."""
import json
import os
import queue
import struct
import subprocess
import sys
from hashlib import sha256
from threading import Thread,Lock


class RemoteAuxiliaryError(RuntimeError):
    def __init__(self,reply):
        self.stage=reply.get('stage','auxiliary_rpc')
        self.error_type=reply.get('error_type','RemoteAuxiliaryError')
        self.error_module='realtime.split_runtime.auxiliary_worker'
        self.error_code=reply.get('error_code')
        self.sqlite_errorcode=reply.get('sqlite_errorcode')
        self.retryable=reply.get('retryable') is True
        super().__init__('auxiliary operation unconfirmed')


def serialized_checked(operation):
    """Serialize background callers of one framed pipe; never used by fit."""
    lock=Lock()
    def call(key,body):
        with lock:return operation.checked(key,body)
    return call


class AuxiliaryOperation:
    def __init__(self,kind,config,*,day=None,timeout=35):
        if kind not in ('status','exceptions','gateway-health'):raise ValueError('invalid auxiliary operation')
        self.timeout=timeout
        self.calls=self.confirmed=self.uncertain=0;self.last_failure=None;self.last_reply={}
        self.fenced=False
        self.process=subprocess.Popen([sys.executable,'-m','realtime.split_runtime.auxiliary_worker'],
            stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,bufsize=0,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0)
        self.responses=queue.Queue(maxsize=1)
        self.reader=Thread(target=self._read,name='l2-aux-response',daemon=True)
        self.reader.start()
        settings={key:config[key] for key in ('root','database','clickhouse_config','async_storage') if key in config}
        settings.update(kind=kind,day=day,parent_pid=os.getpid(),reply_format='bounded-json-v1')
        try:
            if self('__init__',json.dumps(settings).encode())!='CONFIRMED':
                raise RuntimeError('auxiliary initialization rejected')
        except BaseException:
            self.close();raise

    def _read(self):
        while True:
            line=self.process.stdout.readline(4097)
            if not line:
                try:self.responses.put_nowait('UNCERTAIN')
                except queue.Full:pass
                return
            try:
                text=line.decode('ascii').strip()
                reply=json.loads(text) if text.startswith('{') and len(line)<=4096 else text
                self.responses.put(reply,timeout=self.timeout)
            except (queue.Full,UnicodeDecodeError,json.JSONDecodeError):
                self.fenced=True
                try:self.responses.put_nowait({'status':'UNCERTAIN','stage':'auxiliary_reply','error_code':'INVALID_REPLY'})
                except queue.Full:pass
                return

    def __call__(self,key,body):
        key=key.encode('utf-8')
        if not isinstance(body,bytes) or not 0<len(key)<=4096 or not 0<len(body)<=8*1024*1024:
            raise ValueError('auxiliary RPC budget')
        if self.process.poll() is not None or self.fenced:
            self.calls+=1;self.uncertain+=1
            self.last_reply={'status':'UNCERTAIN','stage':'auxiliary_transport','error_code':'PROCESS_UNAVAILABLE'}
            self.last_failure=self.last_reply
            return 'UNCERTAIN'
        try:
            # Keep immutable body bytes; do not allocate a second multi-MiB
            # frame on the parent's I/O thread while it holds the GIL.
            for part in (struct.pack('!II',len(key),len(body)),key,body):
                frame=memoryview(part)
                while frame:
                    written=self.process.stdin.write(frame)
                    if not written:return 'UNCERTAIN'
                    frame=frame[written:]
            self.process.stdin.flush()
            reply=self.responses.get(timeout=self.timeout)
            if not isinstance(reply,dict):reply={'status':reply}
            elif (reply.get('key_sha256')!=sha256(key).hexdigest()
                    or reply.get('body_sha256')!=sha256(body).hexdigest()):
                self.fenced=True
                reply={'status':'UNCERTAIN','stage':'auxiliary_reply','error_code':'ACK_IDENTITY_MISMATCH'}
            result=reply.get('status');self.calls+=1
            self.last_reply=reply
            if result=='CONFIRMED':self.confirmed+=1
            else:self.uncertain+=1;self.last_failure=reply
            return result if result in ('CONFIRMED','CONFLICT','UNCERTAIN') else 'UNCERTAIN'
        except (OSError,queue.Empty):
            # A late ACK must never confirm the next immutable version.
            self.fenced=True;self.calls+=1;self.uncertain+=1
            self.last_reply={'status':'UNCERTAIN','stage':'auxiliary_transport','error_code':'RPC_UNCERTAIN'}
            self.last_failure=self.last_reply
            return 'UNCERTAIN'

    def checked(self,key,body):
        result=self(key,body)
        if result!='CONFIRMED':raise RemoteAuxiliaryError(self.last_reply)
        return result

    def close(self):
        if self.process.stdin is not None and not self.process.stdin.closed:self.process.stdin.close()
        try:self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.terminate();self.process.wait(timeout=5)
        self.reader.join(timeout=1)
        self.process.stdout.close()

    def metrics(self):
        return dict(pid=self.process.pid,alive=self.process.poll() is None,scope='private_auxiliary_no_SDK',
            calls=self.calls,confirmed_total=self.confirmed,uncertain_total=self.uncertain,last_failure=self.last_failure,
            audit_store=self.last_reply.get('audit_store'),fenced=self.fenced)
