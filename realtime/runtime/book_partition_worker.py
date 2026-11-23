"""Derived-only partition worker using the existing normalizer/fitter/codec."""
from collections import deque
from dataclasses import dataclass, field
from time import perf_counter_ns, thread_time_ns
import json
import struct

from realtime.providers.qmt import normalize_qmt_raw
from realtime.runtime.book_capacity import integer
from realtime.runtime.book_ledger import payload_hash, text, digest
from realtime.runtime.public_live_codec import encode_public_live_envelope, decode_public_live_envelope
from realtime.streaming import RawGap
from realtime.streaming.raw_journal import raw_fact_event_id
from realtime.streaming.l2_fit import L2Fitter


_PUBLICATION_V1=struct.Struct(">4sIII")
_PUBLICATION_V2=struct.Struct(">4sIBQQB6QHHII")
_PUBLICATION_STAMPS=("T0","T2","T3","T4","T5","T6")


@dataclass(frozen=True)
class Publication:
    key: str
    partition: int
    replica: str
    epoch: int
    route: str
    e0: int
    header: bytes
    payload: bytes
    authoritative: bool
    timestamps: dict
    _decoded: dict | None = field(default=None,compare=False,repr=False)

    def envelope(self):
        if self._decoded is None:
            object.__setattr__(self,"_decoded",decode_public_live_envelope(self.header,self.payload))
        return self._decoded

    def encode(self):
        text(self.key); digest(self.route)
        integer(self.partition,"partition"); integer(self.epoch,"epoch",minimum=1); integer(self.e0,"e0",minimum=1)
        if self.replica not in ("r0","r1") or type(self.authoritative) is not bool:
            raise ValueError("publication_owner")
        if not isinstance(self.timestamps,dict) or set(self.timestamps)!=set(_PUBLICATION_STAMPS):
            raise ValueError("publication_timestamps")
        stamps=tuple(self.timestamps[name] for name in _PUBLICATION_STAMPS)
        for stamp in stamps: integer(stamp,"timestamp",minimum=1)
        key=self.key.encode("utf-8"); route=self.route.encode("ascii")
        if len(key)>1024 or len(route)!=64 or len(self.header)>65536 or len(self.payload)>1048576:
            raise ValueError("publication_budget")
        try:
            prefix=_PUBLICATION_V2.pack(
                b"BKO2",self.partition,0 if self.replica=="r0" else 1,self.epoch,self.e0,
                int(self.authoritative),*stamps,len(key),len(route),len(self.header),len(self.payload),
            )
        except struct.error as error:
            raise ValueError("publication_budget") from error
        return prefix+key+route+self.header+self.payload

    @classmethod
    def decode(cls,wire):
        if not isinstance(wire,bytes) or not 16<=len(wire)<=2*1024**2:
            raise ValueError("publication_budget")
        if wire[:4]==b"BKO2":
            value=cls._decode_v2(wire)
        elif wire[:4]==b"BKO1":
            value=cls._decode_v1(wire)
        else:
            raise ValueError("publication_bounds")
        value.envelope()
        return value

    @classmethod
    def _decode_v1(cls,wire):
        magic,m,h,p=_PUBLICATION_V1.unpack_from(wire)
        if magic!=b"BKO1" or m>4096 or h>65536 or p>1048576 or len(wire)!=_PUBLICATION_V1.size+m+h+p:
            raise ValueError("publication_bounds")
        meta=json.loads(wire[_PUBLICATION_V1.size:_PUBLICATION_V1.size+m])
        if not isinstance(meta,dict) or set(meta)!={"key","partition","replica","epoch","route","e0","authoritative","timestamps"}:
            raise ValueError("publication_fields")
        value=cls(**meta,header=wire[_PUBLICATION_V1.size+m:_PUBLICATION_V1.size+m+h],payload=wire[_PUBLICATION_V1.size+m+h:])
        cls._validate_metadata(value)
        return value

    @classmethod
    def _decode_v2(cls,wire):
        if len(wire)<_PUBLICATION_V2.size:
            raise ValueError("publication_bounds")
        try:
            unpacked=_PUBLICATION_V2.unpack_from(wire)
        except struct.error as error:
            raise ValueError("publication_bounds") from error
        magic,partition,replica,epoch,e0,authoritative,*tail=unpacked
        stamps=tail[:6]; key_size,route_size,header_size,payload_size=tail[6:]
        total=_PUBLICATION_V2.size+key_size+route_size+header_size+payload_size
        if (magic!=b"BKO2" or replica not in (0,1) or authoritative not in (0,1) or
                key_size<1 or key_size>1024 or route_size!=64 or header_size>65536 or
                payload_size>1048576 or len(wire)!=total):
            raise ValueError("publication_bounds")
        cursor=_PUBLICATION_V2.size
        try:
            key=wire[cursor:cursor+key_size].decode("utf-8"); cursor+=key_size
            route=wire[cursor:cursor+route_size].decode("ascii"); cursor+=route_size
        except UnicodeDecodeError as error:
            raise ValueError("publication_fields") from error
        header=wire[cursor:cursor+header_size]; cursor+=header_size
        payload=wire[cursor:]
        value=cls(key,partition,"r0" if replica==0 else "r1",epoch,route,e0,header,payload,
                  bool(authoritative),dict(zip(_PUBLICATION_STAMPS,stamps)))
        cls._validate_metadata(value)
        return value

    @staticmethod
    def _validate_metadata(value):
        text(value.key); digest(value.route)
        integer(value.partition,"partition"); integer(value.epoch,"epoch",minimum=1); integer(value.e0,"e0",minimum=1)
        if value.replica not in ("r0","r1") or type(value.authoritative) is not bool:
            raise ValueError("publication_owner")
        if not isinstance(value.timestamps,dict) or set(value.timestamps)!=set(_PUBLICATION_STAMPS):
            raise ValueError("publication_timestamps")
        for stamp in value.timestamps.values(): integer(stamp,"timestamp",minimum=1)


class PartitionWorker:
    def __init__(self,routes,*,partition,replica,lease=None,checkpoint_store=None,
                 recovered_cursor=0,mode="counter",clock=perf_counter_ns):
        integer(partition,"partition"); integer(recovered_cursor,"recovered_cursor")
        if not 0 <= partition < routes.partitions or replica not in ("r0","r1") or mode not in ("off","counter","trace"):
            raise ValueError("partition_worker_config")
        if lease is not None and (lease.route,lease.partition,lease.owner)!=(routes.sha256,partition,replica):
            raise ValueError("owner_partition_identity")
        allowed={symbol for symbol,p in routes.assignment.items() if p==partition}
        if checkpoint_store is not None:
            documents=checkpoint_store.load_all()
            if len(documents)>2*max(1,len(allowed)) or any(key[1] not in allowed for key,_ in documents):
                raise ValueError("checkpoint_partition_scope")
        self.routes,self.partition,self.replica,self.lease=routes,partition,replica,lease
        self.mode,self.clock=mode,clock
        self.cursor=recovered_cursor
        self.failure=None
        self.recovery_sealed=False
        self.samples=self.violations=self.max_ns=self.no_output=0
        self.slow=deque(maxlen=128)
        self._snapshot_time=0
        self._source_epoch=None
        self.fitter=L2Fitter(max_depth=10,checkpoint_store=checkpoint_store,
                             max_symbols=max(1,len(allowed)),checkpoint_writes_enabled=False,
                             snapshot_observer=self._snapshot_started)

    def _snapshot_started(self): self._snapshot_time=self.clock()

    def process(self,packet):
        if self.recovery_sealed: raise RuntimeError("recovery_sealed_worker")
        if self.failure: raise RuntimeError("partition_unavailable:"+self.failure)
        try:
            if self.lease is not None: self.lease.guard()
            if (packet.route,packet.partition)!=(self.routes.sha256,self.partition):
                raise RuntimeError("packet_route_mismatch")
            if packet.dispatch_sequence != self.cursor+1:
                raise RuntimeError("dispatch_gap")
            cpu,start=thread_time_ns(),self.clock()
            if start < packet.e0: raise RuntimeError("packet_clock")
            fact=packet.fact(); t2=self.clock()
            input_key=raw_fact_event_id(fact)
            epoch=(fact.source_id,fact.source_session_id,fact.source_generation)
            if self._source_epoch is not None and epoch != self._source_epoch:
                raise RuntimeError("source_epoch_change_requires_recovery")
            self._source_epoch=epoch
            if fact.symbol is not None and self.routes.partition(fact.symbol)!=self.partition:
                raise RuntimeError("symbol_wrong_partition")
            self._snapshot_time=0
            if isinstance(fact,RawGap):
                values=list(self.fitter.apply_gap(fact)); t3=t2
            else:
                normalized,gap=normalize_qmt_raw(fact); t3=self.clock()
                values=list(self.fitter.apply_gap(gap)) if gap else []
                result=self.fitter.apply(normalized)
                if result is not None: values.append(result)
            t5=self.clock()
            outputs=[]
            for index,value in enumerate(values):
                header,payload=encode_public_live_envelope(source_id=fact.source_id,stream="l2-book",
                    event_type="l2.book",payload=value,published_at_utc_ns=getattr(fact,"received_at_utc_ns",getattr(fact,"detected_at_utc_ns",0)))
                t6=self.clock()
                key=input_key if len(values)==1 else input_key+":"+str(index)
                outputs.append(Publication(key,self.partition,self.replica,self.lease.epoch if self.lease else 1,
                    self.routes.sha256,packet.e0,header,payload,self.lease is not None,
                    dict(T0=start,T2=t2,T3=t3,T4=self._snapshot_time or t3,T5=t5,T6=t6)))
            if self.lease is not None: self.lease.guard()
            finish=self.clock()
            elapsed=finish-start
            self.samples+=1; self.max_ns=max(self.max_ns,elapsed); self.violations+=int(elapsed>=1000000)
            self.no_output+=int(not outputs)
            if self.mode=="trace" and elapsed>=1000000:
                self.slow.append(dict(key=input_key,wall_ns=elapsed,thread_cpu_ns=thread_time_ns()-cpu,
                                      decode_ns=t2-start,normalize_ns=t3-t2,fit_ns=t5-t3,
                                      encode_ns=finish-t5,source_sequence=getattr(fact,"source_sequence",None)))
            self.cursor=packet.dispatch_sequence
            return tuple(outputs)
        except Exception as error:
            self.failure=str(error)
            raise

    def snapshot(self):
        return dict(cursor=self.cursor,failure=self.failure,samples=self.samples,
                    ge_1ms=self.violations,max_ns=self.max_ns,no_output=self.no_output,
                    slow=list(self.slow),state=self.fitter.snapshot().__dict__)
