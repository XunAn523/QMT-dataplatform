"""Bounded nonblocking L1/L2 staging primitives; not a running SDK source.

The caller owns the single SDK, sequence identities, durable gap handling and
separate business processes. BUSY means no item was accepted and requires an
external gap signal before the affected derived state can be called complete.
"""
from collections import deque
from dataclasses import dataclass, is_dataclass
from threading import Lock


class LaneError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class LaneGap:
    symbol: str
    feed: str
    first: int
    last: int
    count: int


@dataclass(frozen=True, slots=True)
class LaneBatch:
    gaps: tuple[LaneGap, ...]
    unrecorded_loss: int
    events: tuple[object, ...]


def _positive(value):
    return type(value) is int and value > 0


class _Lane:
    def __init__(self, max_items, max_bytes, gap_keys):
        self._items, self._bytes = deque(), 0
        self._max_items, self._max_bytes, self._gap_keys = max_items, max_bytes, gap_keys
        self._gaps = {}
        self._unrecorded = 0
        self._lock = Lock()

    def _record_loss(self, event):
        key = (event.symbol, event.feed)
        gap = self._gaps.get(key)
        if gap is not None:
            self._gaps[key] = LaneGap(event.symbol, event.feed, min(gap.first, event.sequence),
                                      max(gap.last, event.sequence), gap.count + 1)
        elif len(self._gaps) < self._gap_keys:
            self._gaps[key] = LaneGap(event.symbol, event.feed, event.sequence, event.sequence, 1)
        else:
            self._unrecorded += 1

    def offer(self, event):
        if not self._lock.acquire(blocking=False):
            return 'BUSY_EXTERNAL_GAP_REQUIRED'
        try:
            if len(event.payload) > self._max_bytes:
                self._record_loss(event)
                return 'REJECTED_RECORDED_GAP'
            while len(self._items) >= self._max_items or self._bytes + len(event.payload) > self._max_bytes:
                old = self._items.popleft()
                self._bytes -= len(old.payload)
                self._record_loss(old)
            self._items.append(event)
            self._bytes += len(event.payload)
            return 'PUBLISHED'
        finally:
            self._lock.release()

    def drain(self, limit):
        if not _positive(limit):
            raise LaneError('drain limit must be positive')
        with self._lock:
            events = []
            while self._items and len(events) < limit:
                event = self._items.popleft()
                self._bytes -= len(event.payload)
                events.append(event)
            result = LaneBatch(tuple(self._gaps.values()), self._unrecorded, tuple(events))
            self._gaps.clear()
            self._unrecorded = 0
            return result


class SourceLanes:
    def __init__(self, *, l1_items, l2_items, l1_bytes, l2_bytes, gap_keys):
        if not all(map(_positive, (l1_items, l2_items, l1_bytes, l2_bytes, gap_keys))):
            raise LaneError('lane capacities must be positive')
        self._lanes = {'L1': _Lane(l1_items, l1_bytes, gap_keys),
                       'L2': _Lane(l2_items, l2_bytes, gap_keys)}

    def offer(self, event):
        params = getattr(type(event), '__dataclass_params__', None)
        if (not is_dataclass(event) or not params or not params.frozen
                or getattr(event, 'lane', None) not in self._lanes
                or not isinstance(getattr(event, 'payload', None), bytes) or not event.payload
                or not isinstance(getattr(event, 'symbol', None), str) or not event.symbol
                or not isinstance(getattr(event, 'feed', None), str) or not event.feed
                or not _positive(getattr(event, 'sequence', None))):
            raise LaneError('invalid immutable source event')
        return self._lanes[event.lane].offer(event)

    def drain(self, lane, *, limit):
        if lane not in self._lanes:
            raise LaneError('invalid source lane')
        return self._lanes[lane].drain(limit)
