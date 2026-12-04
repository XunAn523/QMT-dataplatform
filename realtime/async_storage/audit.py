"""Durable audit facts, review tombstones and exact-version delivery tasks."""
import base64
from hashlib import sha256
import json
import time
from uuid import uuid4

from .delta import DeltaView,ABSENT
from .metadata import canonical,Conflict,Backpressure
from realtime.split_runtime.protocol import day_of


def hashed(row):
    row=dict(row);row.pop('content_sha256',None)
    return dict(row,content_sha256=sha256(canonical(row)).hexdigest())


class AuditLog(DeltaView):
    def __init__(self,store,continuation,namespace,*,lane,max_items=100000,max_bytes=64*1024*1024):
        if lane not in {'l1','l2'} or not 1<=max_items<=1000000 or not 1024<=max_bytes<=1024**3:
            raise ValueError('audit retention budget')
        self.lane,self.max_items,self.max_bytes=lane,max_items,max_bytes
        super().__init__(store,continuation,namespace,dict(schema='qmt.audit.v1',lane=lane),
                         ('incidents','reviews','cleared','tasks','meta','budgets','reservations'))

    def validate(self):
        if sum(len(rows) for rows in self.tables.values())>self.max_items:
            raise Backpressure('retained audit item quota')
        if sum(len(canonical(value)) for rows in self.tables.values() for value in rows.values())>self.max_bytes:
            raise Backpressure('retained audit byte quota')

    def get(self,identity):
        row=self.tables['incidents'].get((identity,))
        return json.loads(canonical(row['value'])) if row else None

    def contains(self,identity):return self.get(identity) is not None
    def is_cleared(self,identity):return (identity,) in self.tables['cleared']

    def import_row(self,row):
        if hashed(row)!=row:raise Conflict('incident content checksum differs')
        if self.is_cleared(row['incident_id']):raise Conflict('cleared incident cannot be restored')
        key=(row['incident_id'],)
        with self.transaction():self.set('incidents',key,dict(value=row,synced=False))
        return row

    def record(self,day,code,*,symbol='',details=None):
        body=canonical(details or {}).decode()
        if len(body.encode())>65536:raise ValueError('exception details too large')
        row=hashed(dict(incident_id=uuid4().hex,trading_date=day,recorded_at_utc_ns=time.time_ns(),
            incident_state='APPLIED',symbol=symbol,code=code,details=body,reviewed=0,reviewer='',reviewed_at_utc_ns=None))
        return self.import_row(row)

    def record_aggregate(self,key,value,*,allow_covered=False):
        aggregate=value['aggregate'];identity=sha256(key.encode()).hexdigest()[:32]
        row=hashed(dict(incident_id=identity,trading_date=value['day'],recorded_at_utc_ns=aggregate['first_at_utc_ns'],
            incident_state='APPLIED',symbol=value['symbol'],code=value['code'],details=canonical(aggregate).decode(),
            reviewed=0,reviewer='',reviewed_at_utc_ns=None))
        old=self.get(identity)
        if old:
            before=json.loads(old['details'])
            if old['reviewed']:raise Conflict('reviewed incident cannot be overwritten')
            same=(all(old[k]==row[k] for k in ('trading_date','symbol','code'))
                  and before['first_at_utc_ns']==aggregate['first_at_utc_ns'] and before['first_details']==aggregate['first_details'])
            if not same:raise Conflict('aggregate original identity changed')
            if before['occurrences']>aggregate['occurrences']:
                if allow_covered and before['last_at_utc_ns']>=aggregate['last_at_utc_ns']:return old
                raise Conflict('aggregate occurrence regression')
        return self.import_row(row)

    def pending(self,limit=8):
        if not 1<=limit<=1024:raise ValueError('bounded pending page')
        return [json.loads(canonical(row['value'])) for row in self.tables['incidents'].values() if not row['synced']][:limit]

    def confirm(self,row):
        current=self.tables['incidents'].get((row['incident_id'],))
        if current and current['value']['content_sha256']==row['content_sha256']:
            with self.transaction():self.set('incidents',(row['incident_id'],),dict(current,synced=True))

    def review(self,identity,reviewer):
        if not isinstance(reviewer,str) or not 1<=len(reviewer.strip())<=128:raise ValueError('reviewer required')
        row=self.get(identity)
        if row is None:raise ValueError('unknown incident')
        row=hashed(dict(row,reviewed=1,reviewer=reviewer,reviewed_at_utc_ns=time.time_ns()))
        with self.transaction():
            self.set('incidents',(identity,),dict(value=row,synced=False))
            self.set('reviews',(identity,'REVIEW',uuid4().hex),row)
        return row

    def clear_reviewed(self,identity):
        row=self.get(identity)
        if row is None or not row['reviewed']:raise ValueError('review required before clearing exception')
        with self.transaction():
            self.set('incidents',(identity,))
            self.set('cleared',(identity,),dict(reviewer=row['reviewer'],sha256=row['content_sha256']))
        self.compact()

    def reserve_once(self,day,size,identity,*,max_bytes=64*1024*1024,max_records=16384):
        from datetime import date
        import re
        if (date.fromisoformat(day).isoformat()!=day or type(size) is not int or size<0
            or not re.fullmatch('[0-9a-f]{32}',identity)):raise ValueError('slow evidence reservation identity')
        key=(day,identity);prior=self.tables['reservations'].get(key)
        if prior is not None:
            if prior!=size:raise Conflict('slow evidence bytes changed')
            return True
        old=self.tables['budgets'].get((day,),dict(reserved_bytes=0,reserved_records=0,rejected_records=0))
        if (day,) not in self.tables['budgets'] and len(self.tables['budgets'])>=32:
            raise Backpressure('retained slow evidence day quota; reviewed maintenance required')
        accepted=old['reserved_bytes']+size<=max_bytes and old['reserved_records']<max_records
        value=dict(old)
        if accepted:value.update(reserved_bytes=old['reserved_bytes']+size,reserved_records=old['reserved_records']+1)
        else:value['rejected_records']+=1
        with self.transaction():
            self.set('budgets',(day,),value)
            if accepted:self.set('reservations',key,size)
        return accepted

    def metrics(self):
        return dict(schema='qmt.async-audit.v1',retained_items=sum(map(len,self.tables.values())),
            retained_bytes=sum(len(canonical(v)) for rows in self.tables.values() for v in rows.values()),
            pending_items=sum(not v['synced'] for v in self.tables['incidents'].values()),
            max_items=self.max_items,max_bytes=self.max_bytes,unreviewed_auto_deleted=0)


class DeliveryJournal:
    def __init__(self,log,max_items,max_bytes):
        self.log,self.max_items,self.max_bytes=log,max_items,max_bytes
    def stage(self,key,body):
        identity=(key,sha256(body).hexdigest())
        old=self.log.tables['tasks'].get(identity)
        if old:
            if base64.b64decode(old['body'])!=body:raise Conflict('delivery payload identity differs')
            return
        tasks=self.log.tables['tasks']
        if len(tasks)>=self.max_items or sum(v['bytes'] for v in tasks.values())+len(body)>self.max_bytes:
            raise Backpressure('delivery task capacity')
        with self.log.transaction():self.log.set('tasks',identity,dict(body=base64.b64encode(body).decode(),bytes=len(body),at_ns=time.time_ns()))
    def pending(self):
        tasks=self.log.tables['tasks']
        if len(tasks)>self.max_items or sum(v['bytes'] for v in tasks.values())>self.max_bytes:
            raise Backpressure('recovered delivery task capacity')
        values=[]
        for index,(key,row) in enumerate(tasks.items()):
            body=base64.b64decode(row['body'],validate=True)
            if len(body)!=row['bytes'] or sha256(body).hexdigest()!=key[1]:raise Conflict('delivery recovery checksum differs')
            values.append((row.get('at_ns',index),key,body))
        return [(key[0],body) for _,key,body in sorted(values,key=lambda r:(r[0],*r[1]))]
    def confirm(self,key,body):
        identity=(key,sha256(body).hexdigest())
        if identity in self.log.tables['tasks']:
            with self.log.transaction():self.log.set('tasks',identity)
    def history(self):return self.log.tables['meta'].get(('failure_history',),{})
    def save_history(self,value):
        with self.log.transaction():self.log.set('meta',('failure_history',),value)
    def failure(self,key,body,error,attempt,result,provenance):
        self.log.record(day_of(time.time_ns()),self.log.lane.upper()+'_EXCEPTION_DELIVERY_FAILED',details=dict(
            provenance,key_sha256=sha256(key.encode()).hexdigest(),body_sha256=sha256(body).hexdigest(),
            attempt=attempt,result=result,error_type=type(error).__name__ if error else None))
    def metrics(self):
        return dict(pending_rows=len(self.log.tables['tasks']),pending_bytes=sum(v['bytes'] for v in self.log.tables['tasks'].values()),
                    local_audit_pending=len(self.log.pending(1024)))
    def close(self):self.log.close()
