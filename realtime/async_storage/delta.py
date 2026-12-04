"""Transactional RAM view; native/PG acknowledgement precedes commit visibility."""
from contextlib import contextmanager
import json

from .metadata import canonical,Conflict,Backpressure

ABSENT=object()


class IdentityConflict(Conflict):
    """A durable namespace belongs to another business identity."""


class DeltaView:
    def __init__(self,store,continuation,namespace,identity,tables):
        self.store,self.continuation,self.namespace=store,continuation,namespace
        self.identity=identity;self.tables={name:{} for name in tables}
        self.stack=[];self.closed=False;self.initialized=False;self.since_snapshot=0
        self.continuation.wait(store.restore(namespace,self.replay),'WAIT_RECOVERY')
        if not self.initialized:
            self.continuation.wait(store.append(namespace,canonical(dict(identity=identity,changes=[])),control=True),'WAIT_INITIAL_STATE')
            self.initialized=True

    def wire(self,table,value):return value
    def unwire(self,table,value):return value

    def replay(self,payload):
        document=json.loads(payload)
        if document['identity']!=self.identity:raise IdentityConflict('recovered namespace identity differs')
        if document.get('snapshot'):
            for rows in self.tables.values():rows.clear()
        for table,key,exists,value in document['changes']:
            key=tuple(key)
            if table not in self.tables:raise Conflict('unknown recovered table')
            if exists:self.tables[table][key]=self.unwire(table,value)
            else:self.tables[table].pop(key,None)
        self.initialized=True
        self.validate()

    def validate(self):pass

    def set(self,table,key,value=ABSENT):
        if not self.stack:raise RuntimeError('mutation requires transaction')
        key=tuple(key);target=self.tables[table]
        self.stack[-1].setdefault((table,key),target.get(key,ABSENT))
        if value is ABSENT:target.pop(key,None)
        else:target[key]=value

    @contextmanager
    def transaction(self):
        self.store.check()
        if self.closed:raise Conflict('state view closed')
        changes={};self.stack.append(changes)
        try:
            yield
            if len(self.stack)==1:
                self.validate()
                delta=[]
                for (table,key),old in changes.items():
                    current=self.tables[table].get(key,ABSENT)
                    if current==old:continue
                    delta.append((table,key,current is not ABSENT,None if current is ABSENT else self.wire(table,current)))
                if delta:
                    payload=canonical(dict(identity=self.identity,changes=delta))
                    if len(payload)>16*1024*1024:raise Backpressure('delta transaction payload budget')
                    self.continuation.wait(self.store.append(self.namespace,payload),'WAIT_FACTS_DURABLE')
                    self.since_snapshot+=1
            else:
                outer=self.stack[-2]
                for key,value in changes.items():outer.setdefault(key,value)
        except BaseException:
            for (table,key),old in reversed(tuple(changes.items())):
                if old is ABSENT:self.tables[table].pop(key,None)
                else:self.tables[table][key]=old
            raise
        finally:self.stack.pop()
        if not self.stack and self.since_snapshot>=64:
            try:self.compact()
            except BaseException as error:
                self.store.failed=error
                raise

    def compact(self):
        changes=[[table,list(key),True,self.wire(table,value)] for table,rows in self.tables.items() for key,value in rows.items()]
        body=canonical(dict(identity=self.identity,snapshot=True,changes=changes))
        self.continuation.wait(self.store.compact(self.namespace,body),'WAIT_COMPACT_FACTS')
        self.since_snapshot=0

    def close(self):
        if self.stack:raise Conflict('closing active delta transaction')
        self.closed=True
