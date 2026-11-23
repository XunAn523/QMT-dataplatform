"""Private derived routing and bounded binary frames; public/source wire unchanged."""
from dataclasses import dataclass
import hashlib
import json
import re
import struct
from types import MappingProxyType

from realtime.runtime.book_capacity import integer, symbols
from realtime.runtime.fact_codec import encode_live_fact, decode_live_fact
from realtime.streaming.raw_journal import raw_fact_event_id


@dataclass(frozen=True)
class RouteTable:
    version: int
    partitions: int
    assignment: object
    sha256: str

    def __init__(self, version, assignment, *, partitions):
        integer(version,"route_version",minimum=1)
        integer(partitions,"partitions",minimum=1)
        if partitions > 1024 or not isinstance(assignment,dict):
            raise ValueError("route_bounds")
        symbols(list(assignment))
        if any(type(p) is not int or not 0 <= p < partitions for p in assignment.values()):
            raise ValueError("route_partition")
        object.__setattr__(self,"version",version)
        object.__setattr__(self,"partitions",partitions)
        object.__setattr__(self,"assignment",MappingProxyType(dict(assignment)))
        object.__setattr__(self,"sha256",hashlib.sha256(json.dumps(self.document(),sort_keys=True,separators=(",",":")).encode()).hexdigest())

    def document(self):
        return dict(version=self.version,partitions=self.partitions,assignment=dict(self.assignment))

    def partition(self,symbol):
        return self.assignment.get(symbol)


_HEADER = struct.Struct(">4sIII")


@dataclass(frozen=True)
class Packet:
    route: str
    partition: int
    dispatch_sequence: int
    e0: int
    header: bytes
    payload: bytes

    def __post_init__(self):
        if not isinstance(self.route,str) or re.fullmatch(r"[a-f0-9]{64}",self.route) is None:
            raise ValueError("packet_route")
        integer(self.partition,"partition"); integer(self.dispatch_sequence,"dispatch_sequence",minimum=1)
        integer(self.e0,"e0",minimum=1)
        if self.partition >= 1024 or not isinstance(self.header,bytes) or not isinstance(self.payload,bytes):
            raise ValueError("packet_fields")
        if not 1 <= len(self.header) <= 65536 or len(self.payload) > 1048576:
            raise ValueError("packet_bytes")

    def encode(self):
        meta=json.dumps(dict(route=self.route,partition=self.partition,dispatch_sequence=self.dispatch_sequence,e0=self.e0),separators=(",",":")).encode()
        return _HEADER.pack(b"BKP1",len(meta),len(self.header),len(self.payload))+meta+self.header+self.payload

    @classmethod
    def decode(cls,wire):
        if not isinstance(wire,bytes) or not _HEADER.size <= len(wire) <= 2*1024**2:
            raise ValueError("packet_budget")
        magic,m,h,p=_HEADER.unpack_from(wire)
        if magic != b"BKP1" or m > 1024 or h > 65536 or p > 1048576 or len(wire) != _HEADER.size+m+h+p:
            raise ValueError("packet_bounds")
        offset=_HEADER.size
        meta=json.loads(wire[offset:offset+m]); offset+=m
        if not isinstance(meta,dict) or set(meta) != {"route","partition","dispatch_sequence","e0"}:
            raise ValueError("packet_metadata")
        value=cls(**meta,header=wire[offset:offset+h],payload=wire[offset+h:])
        return value

    def fact(self):
        return decode_live_fact(self.header,self.payload)

    @classmethod
    def from_fact(cls,fact,*,route,partition,dispatch_sequence,e0):
        header,payload=encode_live_fact(fact)
        return cls(route,partition,dispatch_sequence,e0,header,payload)

    @property
    def key(self):
        return raw_fact_event_id(self.fact())
