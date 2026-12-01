"""Versioned Kafka value and deterministic partition admission."""

from dataclasses import asdict, dataclass, field
from datetime import date
import json
import re
from struct import Struct

from realtime.fit_archive.records import MAX_SEQ, canonical, digest, identifier, sha

_HEADER = Struct(">8sI")
_MAGIC = b"QMTBUS01"
MAX_VALUE = 768 * 1024
SYMBOL = re.compile(r"[0-9]{6}\.(SH|SZ|BJ)")
FEEDS = {"l1", "quote", "order", "trade", "gap", "progress", "generation", "barrier"}


class Conflict(RuntimeError):
    """An identity, scope or ordered prefix differs from the accepted input."""


def integer(value, minimum=1):
    if type(value) is not int or not minimum <= value <= MAX_SEQ:
        raise ValueError("integer out of range")
    return value


def hash_id(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{64}", value):
        raise ValueError("SHA-256 required")
    return value


@dataclass(frozen=True)
class Origin:
    source: str
    session: str
    generation: int
    day: str
    lane: str
    sequence: int
    index: int

    def __post_init__(self):
        for value in (self.source, self.session, self.lane):
            identifier(value)
        if date.fromisoformat(self.day).isoformat() != self.day:
            raise ValueError("canonical trading date required")
        integer(self.generation)
        integer(self.sequence)
        integer(self.index, 0)

    @property
    def key(self):
        return digest(asdict(self))


@dataclass(frozen=True)
class Route:
    partitions: int
    epoch: int
    profile: str

    def __post_init__(self):
        if not 1 <= integer(self.partitions) <= 4096:
            raise ValueError("partition limit")
        integer(self.epoch)
        hash_id(self.profile)

    def partition(self, symbol):
        if not isinstance(symbol, str) or not SYMBOL.fullmatch(symbol):
            raise ValueError("canonical symbol required")
        return int(sha(symbol.encode("ascii"))[:16], 16) % self.partitions


@dataclass(frozen=True)
class Event:
    origin: Origin
    symbol: str | None
    kind: str
    partition: int
    ordinal: int
    source_epoch: int
    route_epoch: int
    profile: str
    payload: bytes = field(repr=False)

    def encode(self):
        integer(self.partition, 0)
        for value in (self.ordinal, self.source_epoch, self.route_epoch):
            integer(value)
        hash_id(self.profile)
        if not isinstance(self.payload, bytes) or self.kind not in FEEDS:
            raise ValueError("invalid event kind or payload")
        if self.symbol is None:
            if self.kind not in {"gap", "progress", "generation", "barrier"}:
                raise ValueError("facts need a symbol")
        elif not isinstance(self.symbol, str) or not SYMBOL.fullmatch(self.symbol):
            raise ValueError("invalid symbol")
        meta = {key: value for key, value in vars(self).items() if key not in {"origin", "payload"}}
        header = canonical(dict(meta, origin=asdict(self.origin), origin_id=self.origin.key,
                                payload_sha256=sha(self.payload)))
        wire = _HEADER.pack(_MAGIC, len(header)) + header + self.payload
        if len(wire) > MAX_VALUE:
            raise ValueError("event byte limit")
        return wire

    @classmethod
    def decode(cls, wire):
        if not isinstance(wire, bytes) or not _HEADER.size < len(wire) <= MAX_VALUE:
            raise Conflict("invalid event size")
        magic, size = _HEADER.unpack_from(wire)
        end = _HEADER.size + size
        if magic != _MAGIC or not _HEADER.size < end <= len(wire):
            raise Conflict("invalid event frame")
        try:
            meta = json.loads(wire[_HEADER.size:end])
            meta.pop("origin_id")
            meta.pop("payload_sha256")
            origin = Origin(**meta.pop("origin"))
            event = cls(origin=origin, payload=wire[end:], **meta)
            if event.encode() != wire:
                raise Conflict("event identity, canonical encoding or payload hash differs")
            return event
        except (ValueError, KeyError, TypeError, AttributeError) as exc:
            raise Conflict("invalid event metadata") from exc

    def check_route(self, route, *, l1=False):
        expected = 0 if l1 else self.partition if self.symbol is None else route.partition(self.symbol)
        if (self.route_epoch, self.profile) != (route.epoch, route.profile):
            raise Conflict("event route epoch or profile differs")
        if self.partition != expected or self.partition >= route.partitions:
            raise Conflict("event in the wrong logical partition")
        if (self.kind == "l1" and not l1) or (self.kind in {"quote", "order", "trade"} and l1):
            raise Conflict("event on the wrong feed topic")


@dataclass
class Prefix:
    """Checkpoint after each processed effect with the physical next offset and last accepted value hash."""

    source_epoch: int
    ordinal: int = 0
    last_sha256: str | None = None
    lane_positions: dict = field(default_factory=dict)

    def __post_init__(self):
        integer(self.source_epoch)
        integer(self.ordinal, 0)
        if self.ordinal:
            hash_id(self.last_sha256)
        elif self.last_sha256 is not None:
            raise ValueError("empty prefix has no digest")

    @staticmethod
    def lane(event):
        origin = event.origin
        return digest([origin.source, origin.session, origin.generation, origin.day, origin.lane])

    def check(self, event, wire):
        if event.source_epoch != self.source_epoch:
            raise Conflict("source epoch requires an explicit handoff")
        if self.ordinal and event.ordinal == self.ordinal and sha(wire) == self.last_sha256:
            return False
        if event.ordinal != self.ordinal + 1:
            raise Conflict("duplicate conflict, reordered event or missing ordinal")
        origin = event.origin
        lane = self.lane(event)
        pos = self.lane_positions.get(lane)
        if pos is not None and (origin.sequence, origin.index) <= tuple(pos):
            raise Conflict("original lane position was reused or reordered")
        if pos is None and len(self.lane_positions) >= 256:
            raise Conflict("source lane checkpoint exceeds its bound; rotate the source epoch")
        return True

    def advance(self, event, wire):
        if self.check(event, wire):
            self.ordinal = event.ordinal
            self.last_sha256 = sha(wire)
            self.lane_positions[self.lane(event)] = (event.origin.sequence, event.origin.index)
