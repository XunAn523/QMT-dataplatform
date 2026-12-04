"""Two-minute RAM fact window, immutable native deltas and PG recovery cut.

Ordering, eviction evidence, auction consumption and commit hashes follow the
frozen L1 contract. Each transaction suspends its owner until durable evidence.
"""
import base64
from contextlib import contextmanager
from hashlib import sha256
from itertools import islice
import json
from pathlib import Path
import re
import time

from realtime.intraday_quote_bars.l1_storage_contract import (
    MinuteWalError,MinuteWalBatchError,WalLoss,validate_auction)
from realtime.intraday_quote_bars.l1_input_stage import decode_buffered_l1
from realtime.intraday_quote_bars.two_minute_buffer import L1Fact,_fact_minute
from .delta import DeltaView,IdentityConflict


class L1MinuteWal(DeltaView):
    def __init__(self,store,continuation,*,root,session_id,generation,symbols,fence,loss_sink,
                 max_items,max_payload_bytes,max_disk_bytes,min_free_bytes):
        if (not isinstance(root,Path) or not root.is_absolute() or not re.fullmatch(r'l1-minute-wal-[A-Za-z0-9_-]{1,64}',root.name)
                or not isinstance(session_id,str) or not 0<len(session_id)<=128 or type(generation) is not int or not 0<generation<2**63
                or not isinstance(symbols,tuple) or not symbols or len(set(symbols))!=len(symbols)
                or any(not isinstance(s,str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',s) for s in symbols)
                or type(max_items) is not int or not 1<=max_items<=1000000 or type(max_payload_bytes) is not int or max_payload_bytes<=0
                or getattr(loss_sink,'durable',False) is not True):raise MinuteWalError('invalid WAL configuration')
        if getattr(loss_sink,'source_identity',(session_id,generation))!=(session_id,generation):
            raise MinuteWalError('WAL and loss source identity mismatch')
        self._root=root;self._session,self._generation=session_id,generation
        self.source_identity=(session_id,generation);self._symbols=frozenset(symbols)
        self._fence,self._loss_sink=fence,loss_sink
        self._max_items,self._max_payload_bytes=max_items,max_payload_bytes
        self._projection_cache={};self._projection_bytes=0;self._operation_metrics={};self._reconciling=False
        identity=dict(schema='qmt.l1.wal.v1',session=session_id,generation=generation,symbols=sorted(symbols))
        try:
            super().__init__(store,continuation,'wal:'+root.parent.name+':'+root.name,identity,
                ('state','facts','commits','receipts','auction','consumed'))
        except IdentityConflict as error:
            raise MinuteWalError('WAL ownership marker differs') from error
        self._reconcile()

    def wire(self,table,value):
        if table=='facts':return [value.symbol,value.generation,value.sequence,value.source_time_ns,base64.b64encode(value.payload).decode('ascii')]
        return value

    def unwire(self,table,value):
        if table=='facts':return L1Fact(*value[:4],base64.b64decode(value[4],validate=True))
        return value

    @contextmanager
    def _measure(self,name):
        started=time.monotonic_ns()
        try:yield
        finally:
            elapsed=time.monotonic_ns()-started
            item=self._operation_metrics.setdefault(name,dict(count=0,total_ns=0,max_ns=0))
            item['count']+=1;item['total_ns']+=elapsed;item['max_ns']=max(item['max_ns'],elapsed)

    def operation_metrics(self):return {k:dict(v) for k,v in self._operation_metrics.items()}
    def projection_cache_metrics(self):return dict(items=len(self._projection_cache),bytes=self._projection_bytes,max_items=10000,max_bytes=4*1024*1024)

    def validate(self):
        facts=self.tables['facts'];watermark=self.tables['state'].get(('watermark',))
        if len(facts)>self._max_items or sum(len(v.payload) for v in facts.values())>self._max_payload_bytes:
            raise MinuteWalError('WAL recovered data budget')
        for key,record in facts.items():
            raw=decode_buffered_l1(record)
            if (key!=(record.symbol,record.sequence) or record.symbol not in self._symbols
                    or (raw.source_session_id,raw.source_generation)!=self.source_identity
                    or watermark is None or _fact_minute(record.source_time_ns) not in (watermark-1,watermark)):
                raise MinuteWalError('WAL recovered source identity/window differs')
        if len(self.tables['receipts'])>1000:raise MinuteWalError('loss confirmation capacity exhausted')

    @contextmanager
    def transaction(self):
        outer=not self.stack
        with self._fence.hold(),super().transaction():yield
        if outer and not self._reconciling:self._reconcile()

    def _reconcile(self):
        if self._reconciling:return
        self._reconciling=True
        try:
            for (incident,) in sorted(self.tables['receipts']):
                try:
                    if self._loss_sink.mark_applied(incident) is not True:raise MinuteWalError('loss confirmation pending')
                except Exception as error:raise MinuteWalError('loss confirmation pending') from error
                with self.transaction():self.set('receipts',(incident,))
        finally:self._reconciling=False

    def maintain(self):
        self.store.check();self._reconcile()

    def _auction_consumed(self,symbol,sequence):
        receipt=self.tables['consumed'].get((symbol,sequence))
        if receipt is None:return False
        record=self.tables['facts'].get((symbol,sequence));builder,document=self._load_auction(symbol)
        if (record is None or sha256(record.payload).hexdigest()!=receipt or builder is None
                or document['last'] is None or document['last']['sequence']<sequence
                or not builder.start_ns<=record.source_time_ns<builder.end_ns):
            raise MinuteWalError('auction consumption receipt mismatch')
        return True

    def _losses(self,rows,reason):
        groups={}
        for symbol,minute,sequence in rows:
            if reason in {'WINDOW_EXPIRED','CAPACITY_EVICTION'} and self._auction_consumed(symbol,sequence):continue
            groups.setdefault((symbol,minute),[]).append(sequence)
        for (symbol,minute),sequences in groups.items():
            loss=WalLoss(symbol,minute,min(sequences),max(sequences),len(sequences),reason)
            try:
                incident=self._loss_sink.id_for(loss)
                if not isinstance(incident,str) or not re.fullmatch('[0-9a-f]{64}',incident):raise MinuteWalError('invalid loss incident identity')
                if len(self.tables['receipts'])>=1000:raise MinuteWalError('loss confirmation capacity exhausted')
                if self._loss_sink.record(loss) is not True:raise MinuteWalError('loss evidence could not be persisted')
            except Exception as error:raise MinuteWalError('loss evidence could not be persisted') from error
            self.set('receipts',(incident,),True)

    def advance(self,minute):
        if type(minute) is not int or minute<=0:raise MinuteWalError('invalid watermark')
        with self.transaction():
            old=self.tables['state'].get(('watermark',))
            if old is not None and minute<old:raise MinuteWalError('watermark regression')
            ordered=sorted(self.tables['facts'].values(),key=lambda r:(_fact_minute(r.source_time_ns),r.source_time_ns,r.sequence))
            maximum={}
            for r in ordered:
                key=(r.symbol,_fact_minute(r.source_time_ns));maximum[key]=max(maximum.get(key,0),r.sequence)
            expired=[r for r in ordered if _fact_minute(r.source_time_ns)<minute-1]
            self._losses([(r.symbol,_fact_minute(r.source_time_ns),r.sequence) for r in expired
                if self.tables['commits'].get((r.symbol,_fact_minute(r.source_time_ns)),[0])[0]<maximum[(r.symbol,_fact_minute(r.source_time_ns))]],'WINDOW_EXPIRED')
            for r in expired:
                self.set('facts',(r.symbol,r.sequence));self.set('consumed',(r.symbol,r.sequence))
            for key in tuple(self.tables['commits']):
                if key[1]<minute-1:self.set('commits',key)
            self.set('state',('watermark',),minute)
        for key,(_,size,when) in tuple(self._projection_cache.items()):
            if when<minute-1:self._projection_cache.pop(key);self._projection_bytes-=size

    def append(self,record):
        with self._measure('append'):return self._append(record)

    def append_many(self,records):
        if not isinstance(records,tuple) or not 1<=len(records)<=16 or any(not isinstance(r,L1Fact) for r in records) or sum(len(r.payload) for r in records)>1024*1024:
            raise ValueError('WAL ready batch bounds')
        results=[];failure=None
        with self._measure('append_batch'),self.transaction():
            for record in records:
                try:
                    with self.transaction():results.append(self.append(record))
                except Exception as error:failure=error;break
        if failure is not None:raise MinuteWalBatchError(results) from failure
        return tuple(results)

    def append_after_advance(self,record,minute):
        if self.stack:raise MinuteWalError('nested WAL ready group')
        with self._measure('advance_append'),self.transaction():
            self.advance(minute);return self.append(record)

    def _append(self,record):
        raw=decode_buffered_l1(record)
        if (raw.symbol not in self._symbols or (raw.source_session_id,raw.source_generation)!=self.source_identity
                or record.generation!=self._generation or record.source_time_ns>=2**63 or record.sequence>=2**63):
            raise MinuteWalError('WAL source identity mismatch')
        minute=_fact_minute(record.source_time_ns);size=len(record.payload)
        with self.transaction():
            watermark=self.tables['state'].get(('watermark',))
            if watermark is None or minute not in (watermark-1,watermark):raise MinuteWalError('fact outside the two-minute watermark')
            old=self.tables['facts'].get((record.symbol,record.sequence))
            if old is not None:
                if old!=record:raise MinuteWalError('conflicting WAL fact identity')
                return False
            auction,document=self._load_auction(record.symbol)
            if (auction is not None and document['last'] is not None and auction.start_ns<=record.source_time_ns<auction.end_ns
                    and record.sequence<=document['last']['sequence']):
                self._losses([(record.symbol,minute,record.sequence)],'LATE_AUCTION_SEQUENCE')
                auction.mark_gap();self._save_auction(auction)
            else:
                count=len(self.tables['facts']);used=sum(len(r.payload) for r in self.tables['facts'].values());evicted=[]
                candidates=[]
                if count+1>self._max_items or used+size>self._max_payload_bytes:
                    candidates=sorted(self.tables['facts'].values(),key=lambda r:(_fact_minute(r.source_time_ns),r.source_time_ns,r.sequence))
                for candidate in candidates:
                    if count+1<=self._max_items and used+size<=self._max_payload_bytes:break
                    if (minute,record.source_time_ns,record.sequence)<(_fact_minute(candidate.source_time_ns),candidate.source_time_ns,candidate.sequence):
                        self._losses([(record.symbol,minute,record.sequence)],'CAPACITY_REJECTED');return False
                    evicted.append(candidate);count-=1;used-=len(candidate.payload)
                if count+1>self._max_items or used+size>self._max_payload_bytes:
                    self._losses([(record.symbol,minute,record.sequence)],'CAPACITY_REJECTED');return False
                self._losses([(r.symbol,_fact_minute(r.source_time_ns),r.sequence) for r in evicted],'CAPACITY_EVICTION')
                for r in evicted:
                    self.set('facts',(r.symbol,r.sequence));self.set('consumed',(r.symbol,r.sequence))
                    self.set('commits',(r.symbol,_fact_minute(r.source_time_ns)))
                self.set('commits',(record.symbol,minute));self.set('facts',(record.symbol,record.sequence),record)
                return True
        raise MinuteWalError('late auction sequence recorded; correction required')

    def _snapshot(self,symbol,minute,projected=None,unit_contract='UNVERIFIED'):
        self.store.check()
        if self.closed:raise MinuteWalError('WAL is closed')
        result=tuple(sorted((r for r in self.tables['facts'].values() if r.symbol==symbol and _fact_minute(r.source_time_ns)==minute),key=lambda r:(r.source_time_ns,r.sequence)))
        digest=sha256()
        for record in result:
            key=(record.symbol,record.generation,record.sequence,record.source_time_ns,sha256(record.payload).digest(),unit_contract)
            cached=self._projection_cache.get(key)
            if cached is None:
                raw=decode_buffered_l1(record) if unit_contract=='UNVERIFIED' else decode_buffered_l1(record,unit_contract=unit_contract)
                if (raw.source_session_id,raw.source_generation)!=self.source_identity:raise MinuteWalError('WAL recovered source identity mismatch')
                if projected is not None:
                    from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
                    with self._measure('minute_projection'):
                        fact=(project_l1_snapshot(raw) if unit_contract=='UNVERIFIED' else project_l1_snapshot(raw,unit_contract=unit_contract)).fact
                    size=len(record.payload)+256
                    if len(self._projection_cache)<10000 and self._projection_bytes+size<=4*1024*1024:
                        self._projection_cache[key]=(fact,size,minute);self._projection_bytes+=size
                    projected.append(fact)
            elif projected is not None:projected.append(cached[0])
            digest.update(len(record.payload).to_bytes(8,'big'));digest.update(record.payload)
        return result,digest.hexdigest()

    def snapshot(self,symbol,minute):
        with self._fence.hold(),self._measure('read_snapshot'):return self._snapshot(symbol,minute)
    def snapshot_projected(self,symbol,minute,*,unit_contract='UNVERIFIED'):
        projected=[]
        with self._fence.hold(),self._measure('read_snapshot'):
            records,digest=self._snapshot(symbol,minute,projected,unit_contract)
        return records,digest,tuple(projected)
    def facts(self,symbol,minute):return self.snapshot(symbol,minute)[0]

    def confirm_committed(self,symbol,minute,*,last_sequence,input_sha256,bar_sha256):
        if any(not isinstance(v,str) or not re.fullmatch('[0-9a-f]{64}',v) for v in (input_sha256,bar_sha256)):
            raise MinuteWalError('invalid commit hashes')
        with self.transaction():
            rows,actual=self._snapshot(symbol,minute)
            if not rows or max(r.sequence for r in rows)!=last_sequence or actual!=input_sha256:
                raise MinuteWalError('commit snapshot does not cover current WAL facts')
            self.set('commits',(symbol,minute),[last_sequence,input_sha256,bar_sha256])

    def _load_auction(self,symbol):
        from realtime.intraday_quote_bars.opening_auction import OpeningAuction
        row=self.tables['auction'].get((symbol,))
        if row is None:return None,None
        sequence,payload,digest=row
        if not isinstance(payload,str) or len(payload.encode())>65536 or sha256(payload.encode()).hexdigest()!=digest:
            raise MinuteWalError('auction checkpoint checksum mismatch')
        try:document=json.loads(payload);builder=OpeningAuction.from_checkpoint(document)
        except (TypeError,ValueError) as error:raise MinuteWalError('invalid auction checkpoint') from error
        for name in ('zero_counter_anchor','latest_zero_counter'):
            anchor=document.get(name)
            if anchor is not None and anchor['source_session_id']!=self._session:raise MinuteWalError('auction zero-counter source session mismatch')
        if builder.symbol!=symbol or builder.generation!=self._generation or sequence!=(0 if document['last'] is None else document['last']['sequence']):
            raise MinuteWalError('auction checkpoint identity mismatch')
        return builder,document

    def _save_auction(self,builder):
        old,previous=self._load_auction(builder.symbol)
        row=validate_auction(builder,self._session,self._generation,self._symbols,old,previous)
        self.set('auction',(builder.symbol,),list(row))

    def save_auction_checkpoint(self,builder):
        with self.transaction():self._save_auction(builder)
    def save_initial_auction_checkpoints(self,builders):
        builders=iter(builders)
        while batch:=tuple(islice(builders,128)):
            with self.transaction():
                for builder in batch:self._save_auction(builder)
    def load_auction_checkpoint(self,symbol):
        if symbol not in self._symbols:raise MinuteWalError('auction symbol not configured')
        with self._fence.hold():return self._load_auction(symbol)[0]

    def fold_auction_facts(self,symbol):
        from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
        from realtime.intraday_quote_bars.qmt_l1_units import QMT_L1_PRECISE_UNITS
        if symbol not in self._symbols:raise MinuteWalError('auction symbol not configured')
        with self.transaction():
            builder,document=self._load_auction(symbol)
            if builder is None:raise MinuteWalError('auction checkpoint is not initialized')
            last=0 if document['last'] is None else document['last']['sequence']
            rows=sorted((r for r in self.tables['facts'].values() if r.symbol==symbol and r.sequence>last
                and builder.start_ns<=r.source_time_ns<builder.end_ns),key=lambda r:r.sequence)
            if len(rows)>self._max_items:raise MinuteWalError('auction replay exceeds item budget')
            for r in rows:
                projection=QMT_L1_PRECISE_UNITS if builder.unit_contract==QMT_L1_PRECISE_UNITS else 'UNVERIFIED'
                builder.accept(project_l1_snapshot(decode_buffered_l1(r),unit_contract=projection).fact)
            if rows:
                self._save_auction(builder)
                for r in rows:self.set('consumed',(symbol,r.sequence),sha256(r.payload).hexdigest())
            return len(rows)
