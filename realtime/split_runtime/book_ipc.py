"""Private Book IPC: finite JSON Book bytes are encoded once, decoded once.

This adapter is never used by the original QMT feeds. The public WS envelope
and the existing multipart producer identity/sequence/HWM stay unchanged.
"""
from dataclasses import dataclass
from collections import OrderedDict
from hashlib import sha256
import json
import math
import struct
import time

from realtime.runtime.zmq_live_bus import LiveMessage,ZmqLiveBusError
from realtime.split_runtime.infra import encode

FORMAT='l2-prepared-book.v1'
FORMAT_V2='l2-prepared-book.v2'
MAGIC_V2=b'DPB2\x00'
MAX_BYTES=2_097_152
_STRINGS=('boot_id','event_key','source_session_id','symbol','feed_kind',
    'raw_payload_sha256','worker_release','start_boundary')
_NUMBERS=('trace_version','input_mono_ns','source_generation','source_sequence','book_sequence','worker_pid',
    'callback_mono_ns','worker_started_mono_ns','raw_projected_mono_ns','normalized_mono_ns',
    'fit_started_mono_ns','fit_done_mono_ns','book_projected_mono_ns','publication_started_mono_ns',
    'process_gc_overlap_ns','process_gc_collections_delta','worker_thread_cpu_to_projection_ns')
_FIELDS=(*_STRINGS,*_NUMBERS)
_ALLOWED=frozenset(_FIELDS)
_Q=struct.Struct('!Q');_H=struct.Struct('!H');_MASKS=struct.Struct('!QQ')


def _metadata_v2(message):
    if set(message)-{'kind','stream','payload','timing','cache_reset_epoch_ns'}:
        raise ValueError('unknown private Book metadata')
    flags=int('cache_reset_epoch_ns' in message)|2*int('timing' in message)
    parts=[MAGIC_V2,bytes((flags,))]
    if flags&1:
        epoch=message['cache_reset_epoch_ns']
        if type(epoch) is not int or not 0<=epoch<2**64:raise ValueError('invalid cache epoch')
        parts.append(_Q.pack(epoch))
    if flags&2:
        timing=message['timing']
        if not isinstance(timing,dict) or set(timing)-_ALLOWED:raise ValueError('unknown private timing field')
        mask=nulls=0;values=[]
        for i,key in enumerate(_FIELDS):
            if key not in timing:continue
            mask|=1<<i;value=timing[key]
            if value is None:nulls|=1<<i;continue
            if i<len(_STRINGS):
                if not isinstance(value,str):raise ValueError('private timing string required')
                value=value.encode('utf-8')
                if len(value)>1024:raise ValueError('private timing string budget')
                values.extend((_H.pack(len(value)),value))
            else:
                if type(value) is not int or not 0<=value<2**64:raise ValueError('invalid private timing number')
                values.append(_Q.pack(value))
        parts.extend((_MASKS.pack(mask,nulls),*values))
    return b''.join(parts)


def _decode_metadata_v2(header):
    offset=len(MAGIC_V2);flags=header[offset];offset+=1
    if flags&~3:raise ValueError('private Book flags')
    value=dict(kind='data',stream='l2_book')
    if flags&1:value['cache_reset_epoch_ns']=_Q.unpack_from(header,offset)[0];offset+=8
    if flags&2:
        mask,nulls=_MASKS.unpack_from(header,offset);offset+=16
        if mask>>len(_FIELDS) or nulls&~mask:raise ValueError('private timing bitmap')
        timing={}
        for i,key in enumerate(_FIELDS):
            if not mask&(1<<i):continue
            if nulls&(1<<i):timing[key]=None;continue
            if i<len(_STRINGS):
                size=_H.unpack_from(header,offset)[0];offset+=2
                if size>1024 or offset+size>len(header):raise ValueError('private string size')
                timing[key]=header[offset:offset+size].decode('utf-8');offset+=size
            else:timing[key]=_Q.unpack_from(header,offset)[0];offset+=8
        value['timing']=timing
    if offset!=len(header):raise ValueError('private Book trailing bytes')
    return value


@dataclass(frozen=True,slots=True)
class PreparedBookWire:
    header:bytes
    body:bytes
    def __len__(self):return len(self.header)+len(self.body)


@dataclass(frozen=True,slots=True)
class PreparedBookPayload:
    payload:dict
    body:bytes
    text:str
    digest:str


class BookReplayCache:
    """Single-reader, bounded validated-body cache; headers are never cached."""
    def __init__(self,*,max_items=32,max_bytes=2_097_152):
        if not 1<=max_items<=100 or not 1<=max_bytes<=MAX_BYTES:raise ValueError('replay cache budget')
        self.max_items,self.max_bytes=max_items,max_bytes
        self.items=OrderedDict();self.bytes=0;self.namespace=None
        self.hits=self.misses=self.evicted=self.resets=0

    def get(self,namespace,body):
        if namespace!=self.namespace:
            self.clear();self.namespace=namespace
        value=self.items.get(body)
        if value is not None:self.hits+=1;self.items.move_to_end(body)
        else:self.misses+=1
        return value

    def remember(self,value):
        body=value.body
        if len(body)>self.max_bytes:return
        while self.items and (len(self.items)>=self.max_items or self.bytes+len(body)>self.max_bytes):
            key,_=self.items.popitem(last=False);self.bytes-=len(key);self.evicted+=1
        self.items[body]=value;self.bytes+=len(body)

    def clear(self):self.items.clear();self.bytes=0;self.namespace=None;self.resets+=1

    def metrics(self):
        return dict(hits=self.hits,misses=self.misses,items=len(self.items),body_bytes=self.bytes,
            evicted=self.evicted,resets=self.resets,max_items=self.max_items,max_body_bytes=self.max_bytes)


@dataclass(frozen=True)
class BookLiveMessage(LiveMessage):
    prepared_book:PreparedBookPayload|None=None
    decode_observation:tuple|None=None
    readiness_observed_mono_ns:int|None=None
    decode_completed_mono_ns:int|None=None


def prepare_wire(message,body,*,format=FORMAT):
    if message.get('kind')!='data' or message.get('stream')!='l2_book' or not isinstance(body,bytes):
        raise ValueError('private Book data only')
    if format==FORMAT_V2:header=_metadata_v2(message)
    elif format==FORMAT:
        metadata={key:value for key,value in message.items() if key!='payload'}
        header=encode(dict(format=FORMAT,message=metadata))
    else:raise ValueError('unknown private Book format')
    wire=PreparedBookWire(header,body)
    if len(wire)>MAX_BYTES or len(wire.header)>65536:raise ValueError('private Book byte budget')
    return wire


def _reject(value):raise ValueError('nonfinite Book JSON')


def _float(value):
    result=float(value)
    if not math.isfinite(result):raise ValueError('nonfinite Book number')
    return result


def decode_book(message,*,decode_observation=None,readiness_observed_mono_ns=None,cache=None):
    if message.binary_header is None:return message
    try:
        if (message.topic!='split.l2' or message.producer_replica_id!='split-l2'
                or message.binary_payload is None
                or len(message.binary_header)>65536
                or len(message.binary_header)+len(message.binary_payload)>MAX_BYTES):
            raise ValueError('private Book scope/byte budget')
        if message.binary_header.startswith(MAGIC_V2):value=_decode_metadata_v2(message.binary_header)
        else:
            document=json.loads(message.binary_header,parse_constant=_reject,parse_float=_float)
            if set(document)!={'format','message'} or document['format']!=FORMAT:
                raise ValueError('private Book format')
            value=document['message']
        if (not isinstance(value,dict) or value.get('kind')!='data' or value.get('stream')!='l2_book'
                or 'payload' in value):raise ValueError('private Book metadata')
        body=message.binary_payload
        namespace=(message.producer_replica_id,message.producer_boot_epoch,value.get('cache_reset_epoch_ns'))
        prepared=cache.get(namespace,body) if cache is not None else None
        if prepared is None:
            text=body.decode('utf-8')
            payload=json.loads(text,parse_constant=_reject,parse_float=_float)
            if not isinstance(payload,dict) or not isinstance(payload.get('symbol'),str):
                raise ValueError('private Book object required')
            prepared=PreparedBookPayload(payload,body,text,sha256(body).hexdigest())
            if cache is not None:cache.remember(prepared)
        payload=prepared.payload
        return BookLiveMessage(**dict(message.__dict__,payload=dict(value,payload=payload)),prepared_book=prepared,
            decode_observation=decode_observation,readiness_observed_mono_ns=readiness_observed_mono_ns,
            decode_completed_mono_ns=time.monotonic_ns())
    except (ValueError,TypeError,UnicodeDecodeError,KeyError,IndexError,struct.error) as error:
        raise ZmqLiveBusError('private Book IPC rejected') from error
