"""Bounded staging for L1 facts, with explicit loss evidence.

Not a durable WAL, a feed callback, a ClickHouse writer, or a background task.
Callers must serialize access and separately account for failures before offer.
"""
from collections import OrderedDict
from dataclasses import dataclass

MINUTE_NS = 60_000_000_000


class BufferError(ValueError):
    pass


def _positive(value):
    return type(value) is int and value > 0


def _fact_minute(timestamp_ns: int) -> int:
    minute, offset = divmod(timestamp_ns, MINUTE_NS)
    # Exactly 15:00:00 Shanghai belongs to the closing 14:59–15:00 bar.
    if offset == 0 and (minute + 8 * 60) % (24 * 60) == 15 * 60:
        return minute - 1
    return minute


@dataclass(frozen=True, slots=True)
class L1Fact:
    symbol: str
    generation: int
    sequence: int
    source_time_ns: int
    payload: bytes


@dataclass(frozen=True, slots=True)
class Gap:
    symbol: str
    minute: int
    dropped: int
    reason: str


class TwoMinuteBuffer:
    def __init__(self, *, max_items: int, max_bytes: int, generation: int, max_gap_keys: int = 4096):
        if not all(map(_positive, (max_items, max_bytes, generation, max_gap_keys))):
            raise BufferError('invalid capacity or generation')
        self.max_items, self.max_bytes, self.generation = max_items, max_bytes, generation
        self.max_gap_keys = max_gap_keys
        self._minute = None
        self._facts = OrderedDict()
        self._committed = set()
        self._bytes = 0
        self._gaps = OrderedDict()
        self.unrecorded_gap_events = 0

    def _drop(self, key, reason):
        item = self._facts.pop(key)
        self._bytes -= len(item.payload)
        self._committed.discard((item.symbol, _fact_minute(item.source_time_ns)))
        self._record_gap(item, reason)

    def _record_gap(self, item, reason):
        self._committed.discard((item.symbol, _fact_minute(item.source_time_ns)))
        gap_key = (item.symbol, _fact_minute(item.source_time_ns), reason)
        if gap_key in self._gaps:
            self._gaps[gap_key] += 1
        elif len(self._gaps) < self.max_gap_keys:
            self._gaps[gap_key] = 1
        else:
            self.unrecorded_gap_events += 1

    def advance(self, minute: int):
        if not _positive(minute) or (self._minute is not None and minute < self._minute):
            raise BufferError('watermark must be a positive non-decreasing minute')
        self._minute = minute
        for key, item in tuple(self._facts.items()):
            if _fact_minute(item.source_time_ns) < minute - 1:
                minute_key = (item.symbol, _fact_minute(item.source_time_ns))
                if minute_key in self._committed:
                    self._facts.pop(key)
                    self._bytes -= len(item.payload)
                else:
                    self._drop(key, 'window_expired')
        self._committed = {key for key in self._committed if key[1] >= minute - 1}

    def offer(self, item: L1Fact) -> bool:
        if (not isinstance(item, L1Fact) or not isinstance(item.symbol, str) or
            not item.symbol or item.symbol != item.symbol.strip() or len(item.symbol) > 32 or
            not _positive(item.generation) or item.generation != self.generation or not _positive(item.sequence) or
            not _positive(item.source_time_ns) or not isinstance(item.payload, bytes) or not item.payload):
            raise BufferError('invalid fact')
        if self._minute is None or _fact_minute(item.source_time_ns) not in (self._minute - 1, self._minute):
            raise BufferError('fact is outside the approved two-minute watermark')
        if len(item.payload) > self.max_bytes:
            raise BufferError('fact exceeds the entire byte budget')
        key = (item.symbol, item.generation, item.sequence)
        previous = self._facts.get(key)
        if previous is not None:
            if previous != item:
                raise BufferError('conflicting fact identity')
            return False
        remaining_items, remaining_bytes = len(self._facts), self._bytes
        evictions = []
        for oldest_key in sorted(self._facts, key=lambda candidate: self._facts[candidate].source_time_ns):
            if remaining_items < self.max_items and remaining_bytes + len(item.payload) <= self.max_bytes:
                break
            if item.source_time_ns < self._facts[oldest_key].source_time_ns:
                self._record_gap(item, 'capacity')
                return False
            evictions.append(oldest_key)
            remaining_items -= 1
            remaining_bytes -= len(self._facts[oldest_key].payload)
        for oldest_key in evictions:
            self._drop(oldest_key, 'capacity')
        self._committed.discard((item.symbol, _fact_minute(item.source_time_ns)))
        self._facts[key] = item
        self._committed.discard((item.symbol, item.source_time_ns // MINUTE_NS))
        self._bytes += len(item.payload)
        return True

    def facts(self, symbol: str, minute: int) -> tuple[L1Fact, ...]:
        return tuple(item for item in self._facts.values()
                     if item.symbol == symbol and _fact_minute(item.source_time_ns) == minute)

    def gaps(self) -> tuple[Gap, ...]:
        return tuple(Gap(symbol, minute, count, reason) for (symbol, minute, reason), count in self._gaps.items())

    def mark_committed(self, symbol: str, minute: int, *, generation: int, last_sequence: int) -> None:
        """Record a verified external commit while retaining the two-minute window."""
        if generation != self.generation or not _positive(last_sequence):
            raise BufferError('commit identity does not match generation')
        matching = self.facts(symbol, minute)
        if not matching or max(item.sequence for item in matching) != last_sequence:
            raise BufferError('commit does not cover the current minute version')
        self._committed.add((symbol, minute))
