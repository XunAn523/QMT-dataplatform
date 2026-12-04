"""Independently retained planned/applied/exact-version-synced L1 loss evidence."""
from dataclasses import asdict
from contextlib import contextmanager
from hashlib import sha256
import json
from pathlib import Path
import re
import time

from realtime.intraday_quote_bars.l1_storage_contract import WalLoss,LossSpoolError,LossIncident
from .delta import DeltaView


class L1LossSpool(DeltaView):
    durable=True
    def __init__(self,store,continuation,*,root,session_id,generation,fence,max_records,max_payload_bytes,max_disk_bytes,min_free_bytes):
        if (not isinstance(root,Path) or not root.is_absolute() or not re.fullmatch(r'l1-exception-spool-[A-Za-z0-9_-]{1,64}',root.name)
                or not isinstance(session_id,str) or not 0<len(session_id)<=128 or type(generation) is not int or not 0<generation<2**63
                or type(max_records) is not int or not 1<=max_records<=1000000 or type(max_payload_bytes) is not int or max_payload_bytes<=0):
            raise LossSpoolError('invalid loss configuration')
        self.source_identity=(session_id,generation);self.storage_root=root
        self._session,self._generation=session_id,generation
        self._max_records,self._max_payload_bytes=max_records,max_payload_bytes
        self.fence=fence
        identity=dict(schema='qmt.l1.loss.v1',session=session_id,generation=generation)
        super().__init__(store,continuation,'loss:'+root.name,identity,('incidents','cleared'))

    @contextmanager
    def transaction(self):
        with self.fence.hold(),super().transaction():yield

    def _encode(self,loss):
        if (not isinstance(loss,WalLoss) or not isinstance(loss.symbol,str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',loss.symbol)
                or any(type(v) is not int or not 0<v<2**63 for v in (loss.minute,loss.first_sequence,loss.last_sequence,loss.count))
                or loss.last_sequence<loss.first_sequence or loss.count>loss.last_sequence-loss.first_sequence+1
                or loss.reason not in {'WINDOW_EXPIRED','CAPACITY_EVICTION','CAPACITY_REJECTED'} or loss.phase!='PLANNED'):
            raise LossSpoolError('invalid planned loss')
        return json.dumps(dict(session_id=self._session,generation=self._generation,loss=asdict(loss)),
            sort_keys=True,separators=(',',':'),ensure_ascii=True)

    def id_for(self,loss):return sha256(self._encode(loss).encode()).hexdigest()

    def validate(self):
        rows=self.tables['incidents']
        from .metadata import canonical
        if (len(rows)+len(self.tables['cleared'])>self._max_records or sum(len(v['payload'].encode()) for v in rows.values())
            +sum(len(canonical(v)) for v in self.tables['cleared'].values())>self._max_payload_bytes):
            raise LossSpoolError('exception spool capacity exhausted')
        for (key,),row in rows.items():
            if sha256(row['payload'].encode()).hexdigest()!=key or row['state'] not in {'PLANNED','APPLIED'}:
                raise LossSpoolError('loss record checksum/state differs')
            value=json.loads(row['payload'])
            if (value['session_id'],value['generation'])!=self.source_identity:raise LossSpoolError('loss source identity differs')
        from .audit import hashed
        for (key,),value in self.tables['cleared'].items():
            proof=value['review'];details=json.loads(proof['details'])
            if (proof['incident_id']!=key or proof['reviewed']!=1 or not proof['reviewer'] or hashed(proof)!=proof
                or (details['session_id'],details['generation'])!=self.source_identity
                or self.id_for(WalLoss(**details['loss']))!=key):raise LossSpoolError('cleared loss review differs')

    def record(self,loss):
        payload=self._encode(loss);key=self.id_for(loss)
        if (key,) in self.tables['cleared']:return True
        with self.transaction():
            previous=self.tables['incidents'].get((key,))
            if previous:
                if previous['payload']!=payload:raise LossSpoolError('loss identity conflict')
            else:self.set('incidents',(key,),dict(payload=payload,recorded=time.time_ns(),state='PLANNED',synced=''))
        return True

    def _item(self,key):
        if not isinstance(key,str) or not re.fullmatch('[0-9a-f]{64}',key):raise LossSpoolError('invalid incident id')
        row=self.tables['incidents'].get((key,))
        if row is None or sha256(row['payload'].encode()).hexdigest()!=key:raise LossSpoolError('incident missing or checksum mismatch')
        return row

    def mark_applied(self,key):
        if (key,) in self.tables['cleared']:return True
        with self.transaction():self.set('incidents',(key,),dict(self._item(key),state='APPLIED'))
        return True

    def mark_synced(self,key,*,expected_state):
        if expected_state not in {'PLANNED','APPLIED'}:raise LossSpoolError('invalid incident sync acknowledgement')
        if (key,) in self.tables['cleared']:return True
        with self.transaction():
            row=self._item(key)
            if row['state']!=expected_state:return False
            self.set('incidents',(key,),dict(row,synced=expected_state))
        return True

    def _read(self,limit,only_unsynced):
        self.store.check()
        if self.closed or type(limit) is not int or not 1<=limit<=1000:raise LossSpoolError('invalid loss read')
        rows=sorted(self.tables['incidents'].items(),key=lambda item:(item[1]['recorded'],item[0]))
        return tuple(LossIncident(k[0],v['recorded'],WalLoss(**json.loads(v['payload'])['loss']),v['state'])
            for k,v in rows if not only_unsynced or v['state']!=v['synced'])[:limit]

    def pending(self,*,limit):return self._read(limit,False)
    def unsynced(self,*,limit):return self._read(limit,True)

    def clear_reviewed(self,key,proof):
        """Retain proof so replayed loss planning/ACK cannot resurrect a cleared row."""
        from .audit import hashed
        details=json.loads(proof['details'])
        if (proof.get('incident_id')!=key or proof.get('reviewed')!=1 or not proof.get('reviewer') or hashed(proof)!=proof
            or (details.get('session_id'),details.get('generation'))!=self.source_identity):
            raise LossSpoolError('exact durable review proof required')
        loss=WalLoss(**details['loss'])
        if self.id_for(loss)!=key:raise LossSpoolError('review belongs to another loss')
        if (key,) in self.tables['cleared']:return
        row=self.tables['incidents'].get((key,))
        if row and json.loads(row['payload'])!=details:raise LossSpoolError('reviewed loss content differs')
        with self.transaction():
            self.set('incidents',(key,))
            self.set('cleared',(key,),dict(original=row,review=proof))
        self.compact()
