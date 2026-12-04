"""RAM session view with explicit native-payload and PG transaction barriers."""
from contextlib import contextmanager
from datetime import date
from hashlib import sha256
import json
import time
from uuid import uuid4

from .metadata import DecisionKey,Conflict,Backpressure,Unavailable


def encode(value):
    return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode('utf8')


MISSING=object()


class SessionState:
    def __init__(self,store,continuation,owner,day):
        if date.fromisoformat(day).isoformat()!=day:raise ValueError('canonical session day required')
        self.store,self.continuation,self.owner,self.day=store,continuation,owner,day
        self.namespace='session:'+owner.lane+':'+day
        self.values={};self.outbox={};self.versions={}
        self.dirty={};self.puts={};self.acks=[];self.undo={}
        self.batched=False;self.closed=False;self.failed=None
        self.metrics=dict(commits=0,rollbacks=0,commit_failures=0,commit_max_ns=0,flush_barriers=0)
        self.wait(self._load(),'WAIT_SESSION_RECOVERY')
        identity=dict(schema='split-session.v1',day=day,lane=owner.lane)
        if self.get('identity') not in (None,identity):raise Conflict('session identity differs')
        self.put('identity',identity)

    def wait(self,operation,phase):return self.continuation.wait(operation,phase)

    async def _load(self):
        cursor='';used=0
        while page:=await self.store.metadata.state_page(self.namespace,after=cursor,limit=128):
            for row in page:
                used+=len(row['payload'])
                if used>64*1024*1024:raise Backpressure('recovered state byte budget')
                self.values[row['key']]=(row['revision'],row['payload'])
            cursor=page[-1]['key']
        cursor='';used=0
        while page:=await self.store.metadata.outbox_page(self.namespace,after=cursor,limit=128):
            for row in page:
                receipt=await self.store.metadata.receipt_view(row['receipt_id'])
                payload=await self.store.read_receipt(receipt)
                used+=len(payload)
                if used>32*1024*1024 or len(self.outbox)>=8192:raise Backpressure('recovered outbox budget')
                if sha256(payload).digest()!=row['payload_sha256']:raise Conflict('outbox receipt differs')
                self.outbox[row['key']]=(row['revision'],payload,row['receipt_id'])
                self.versions[row['key']]=row['revision']
            cursor=page[-1]['key']

    def guard(self):
        self.owner.guard();self.store.check()
        if self.closed or self.failed:raise Unavailable('session needs recovery') from self.failed

    def get(self,key,default=None):
        self.guard()
        item=self.values.get(key)
        return default if item is None else json.loads(item[1])

    def remember(self,table,key):
        identity=(table,key)
        if identity not in self.undo:self.undo[identity]=getattr(self,table).get(key,MISSING)

    def put(self,key,value):
        self.guard();body=encode(value)
        if len(body)>1024*1024:raise Backpressure('state value budget')
        old=self.values.get(key)
        if old and old[1]==body:return
        used=sum(len(v[1]) for v in self.values.values())-(len(old[1]) if old else 0)+len(body)
        if used>64*1024*1024:raise Backpressure('state byte budget')
        self.remember('values',key)
        row=((old[0] if old else 0)+1,body)
        self.values[key]=self.dirty[key]=row
        if not self.batched:self.flush_updates()

    async def _version(self,key):
        async with self.store.metadata._admission(512):
            async with self.store.metadata._transaction() as db:
                value=await db.fetchval('SELECT revision FROM qmt_storage.outbox_heads '
                    'WHERE deployment=$1 AND namespace=$2 AND key=$3',self.store.metadata.deployment,self.namespace,key)
                return value or 0

    def enqueue(self,key,value):
        self.guard();body=encode(value)
        if len(body)>1024*1024:raise Backpressure('outbox value bound')
        used=sum(len(v[1]) for k,v in self.outbox.items() if k!=key)
        if used+len(body)>32*1024*1024 or len(self.outbox)-(key in self.outbox)>=8192:
            raise Backpressure('outbox capacity')
        previous=self.versions.get(key)
        if previous is None:previous=self.wait(self._version(key),'WAIT_OUTBOX_VERSION')
        version=previous+1
        self.remember('outbox',key);self.remember('versions',key)
        self.outbox[key]=(version,body,None);self.versions[key]=version
        self.puts[key]=(version,body)
        if not self.batched:self.flush_updates()

    def pending(self,limit=64):return self.pending_after('',limit)

    def pending_after(self,cursor='',limit=64):
        self.guard()
        if type(limit) is not int or not 1<=limit<=1024:raise ValueError('outbox limit')
        return [(k,json.loads(body),sha256(body).hexdigest()) for k in sorted(self.outbox) if k>cursor
                for _,body,_ in [self.outbox[k]]][:limit]

    def acknowledge(self,key,digest):
        self.guard();old=self.outbox.get(key)
        if old is None or sha256(old[1]).hexdigest()!=digest:return
        self.remember('outbox',key);del self.outbox[key]
        self.acks.append((key,old[0],digest))
        if not self.batched:self.flush_updates()

    def outbox_metrics(self):return dict(items=len(self.outbox),bytes=sum(len(v[1]) for v in self.outbox.values()))
    def transaction_metrics(self):return dict(self.metrics)

    def _rollback(self):
        for (table,key),old in self.undo.items():
            target=getattr(self,table)
            if old is MISSING:target.pop(key,None)
            else:target[key]=old
        self.undo.clear();self.dirty.clear();self.puts.clear();self.acks.clear()
        self.metrics['rollbacks']+=1

    @contextmanager
    def batch_updates(self):
        self.guard()
        if self.batched:raise RuntimeError('nested session batch')
        self.batched=True
        try:
            yield
            self.flush_updates()
        except BaseException:
            self._rollback()
            raise
        finally:self.batched=False

    async def _flush(self):
        puts=[];receipts={}
        for key,(revision,body) in self.puts.items():
            receipt=await self.store.append('outbox:'+self.day,body,recovery=False)
            puts.append((key,revision,receipt.receipt_id,{}));receipts[key]=receipt
        await self.store.metadata.session_commit('session:'+uuid4().hex,self.namespace,
            [(k,*v) for k,v in self.dirty.items()],puts,list(self.acks))
        for key,receipt in receipts.items():
            old=self.outbox.get(key)
            if old and old[0]==self.puts[key][0]:self.outbox[key]=(old[0],old[1],receipt.receipt_id)

    def flush_updates(self):
        self.guard()
        if not self.dirty and not self.puts and not self.acks:return
        started=time.monotonic_ns()
        try:
            self.wait(self._flush(),'WAIT_SESSION_COMMIT')
            self.metrics['commits']+=1;self.metrics['flush_barriers']+=1
            self.undo.clear();self.dirty.clear();self.puts.clear();self.acks.clear()
        except BaseException as error:
            self.metrics['commit_failures']+=1;self.failed=error
            raise
        finally:self.metrics['commit_max_ns']=max(self.metrics['commit_max_ns'],time.monotonic_ns()-started)

    def reserve_many(self,keys):
        self.guard()
        if not isinstance(keys,(tuple,list)) or not 1<=len(keys)<=5:raise ValueError('bounded reservation required')
        values=[]
        for key in keys:
            if not isinstance(key,dict) or set(key)!={'trading_date','symbol','period','label_ns'} or key['trading_date']!=self.day:
                raise ValueError('invalid reservation identity')
            value=DecisionKey(**key);value.validate();values.append(value)
        if len(set(values))!=len(values):raise ValueError('duplicate reservation')
        self.flush_updates()
        async def reserve():
            payload=encode(dict(keys=keys,dependencies=self.store.dependencies))
            receipt=await self.store.append('decisions:'+self.day,payload,control=True,recovery=False)
            result=await self.store.metadata.reserve('reserve:'+receipt.receipt_id,values,receipt.receipt_id,receipt.payload_sha256)
            return tuple(result.value['won'])
        try:return self.wait(reserve(),'WAIT_PUBLICATION_DECISION')
        except BaseException as error:
            self.failed=error
            raise

    def reserve(self,**key):return self.reserve_many((key,))[0]
    def revision(self,symbol,label):
        key=f'revision:{symbol}:{label}';revision=self.get(key,0)+1;self.put(key,revision);return revision

    def close(self):
        if self.closed:return
        if not self.failed:self.flush_updates()
        self.closed=True

    def clean(self):
        self.guard()
        if self.batched:raise Conflict('session cleanup during transaction')
        self.wait(self.store.metadata.session_reset('cleanup:'+uuid4().hex,self.namespace,cleaned=True,day=self.day),'WAIT_SESSION_CLEANUP')
        identity=self.values.get('identity')
        self.values={'identity':identity,'cleaned':(1,b'true')}
        self.outbox.clear();self.versions.clear();self.undo.clear();self.dirty.clear();self.puts.clear();self.acks.clear()
