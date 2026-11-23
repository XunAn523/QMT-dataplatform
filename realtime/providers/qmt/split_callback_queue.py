"""Bounded QMT callback lanes with ordered per-feed loss barriers.

The single publisher consumes a gap marker after earlier queued facts for the
same symbol/feed and before later facts. During that barrier, additional input
for the affected symbol/feed is dropped and coalesced into exact contiguous
ranges; other symbols and the other lane remain eligible for publication.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
import queue
from threading import Lock,Condition
import time

from realtime.fast_ingress.python.native_ring import NativeObjectRing
from realtime.streaming.contracts import FeedKind


@dataclass(frozen=True)
class CallbackGap:
    target: object
    sequence_start: int
    sequence_end: int
    detected_at_utc_ns: int


class _Lane:
    def __init__(self, *, capacity, native, max_gap_keys):
        self.ring = NativeObjectRing(capacity) if native else queue.Queue(capacity)
        self.native = native
        self.max_gap_keys = max_gap_keys
        self.lock = Lock()
        self.pending = {}
        self.depth = 0
        self.blocked = set()
        self.ranges = {}
        self.ready = deque()
        self.ready_set = set()
        self.active = {}
        self.overflow_total = 0

    @staticmethod
    def key(event):
        return event.target.feed, event.target.symbol

    def _ready_if_possible(self, key):
        if (key in self.ranges and not self.pending.get(key, 0)
                and key not in self.active and key not in self.ready_set):
            self.ready.append(key)
            self.ready_set.add(key)

    def _drop(self, event, key):
        if key not in self.blocked and len(self.blocked) >= self.max_gap_keys:
            raise RuntimeError('callback gap identity capacity exhausted')
        previous = self.ranges.get(key)
        if previous is None:
            previous = self.active.get(key)
        if previous is not None and event.feed_sequence != previous.sequence_end + 1:
            raise RuntimeError('callback gap sequence is not contiguous')
        self.blocked.add(key)
        range_start = (self.ranges[key].sequence_start if key in self.ranges else event.feed_sequence)
        self.ranges[key] = CallbackGap(event.target,
            range_start, event.feed_sequence, event.received_at_utc_ns)
        self.overflow_total += 1
        self._ready_if_possible(key)

    def offer(self, event):
        key = self.key(event)
        with self.lock:
            if key in self.blocked:
                self._drop(event, key)
                raise queue.Full
            try:
                self.ring.put_nowait(event)
            except queue.Full:
                self._drop(event, key)
                raise
            self.pending[key] = self.pending.get(key, 0) + 1
            self.depth += 1

    def get_nowait(self):
        with self.lock:
            if self.ready:
                key = self.ready.popleft()
                self.ready_set.remove(key)
                marker = self.ranges.pop(key)
                self.active[key] = marker
                return marker
            item = self.ring.get_nowait()
            self.depth -= 1
            return item

    def task_done(self, item, *, requeue_gap=False):
        key = self.key(item)
        with self.lock:
            if isinstance(item, CallbackGap):
                del self.active[key]
                if requeue_gap:
                    later = self.ranges.get(key)
                    if later is not None and later.sequence_start != item.sequence_end + 1:
                        raise RuntimeError('callback gap retry range is not contiguous')
                    self.ranges[key] = CallbackGap(item.target, item.sequence_start,
                        item.sequence_end if later is None else later.sequence_end,
                        item.detected_at_utc_ns if later is None else later.detected_at_utc_ns)
                if key not in self.ranges:
                    self.blocked.remove(key)
                else:
                    self._ready_if_possible(key)
            else:
                self.ring.task_done()
                count = self.pending[key] - 1
                if count:
                    self.pending[key] = count
                else:
                    del self.pending[key]
                    self._ready_if_possible(key)

    def qsize(self):
        with self.lock:
            return self.depth

    def pending_gap_count(self):
        with self.lock:
            return len(self.blocked)

    def has_queued_work(self):
        with self.lock:
            return self.depth > 0 or bool(self.ready)

    def close(self):
        if self.native:
            self.ring.close()


class SplitCallbackQueue:
    def __init__(self, *, l1_capacity: int, l2_capacity: int, native: bool, max_gap_keys: int):
        if any(type(value) is not int or value <= 0 for value in (l1_capacity, l2_capacity, max_gap_keys)) or not isinstance(native, bool):
            raise ValueError('callback lane capacities must be positive integers')
        self._l1 = _Lane(capacity=l1_capacity, native=native, max_gap_keys=max_gap_keys)
        try:
            self._l2 = _Lane(capacity=l2_capacity, native=native, max_gap_keys=max_gap_keys)
        except BaseException:
            self._l1.close()
            raise
        self.maxsize = l1_capacity + l2_capacity
        self._next_l1 = True
        self._last_consumed = None
        self._available=Condition()
        self._closed=False

    @property
    def l1_overflow(self): return self._l1.overflow_total
    @property
    def l2_overflow(self): return self._l2.overflow_total

    def put_nowait(self, event):
        with self._available:
            if self._closed:raise RuntimeError('callback queue closed')
            feed = event.target.feed
            try:
                if feed is FeedKind.L1_TICK:self._l1.offer(event)
                elif feed in (FeedKind.L2_QUOTE, FeedKind.L2_ORDER, FeedKind.L2_TRANSACTION):self._l2.offer(event)
                else:raise ValueError('unsupported callback feed')
            finally:
                # A Full result can create a deliverable ordered gap barrier.
                self._available.notify()

    def get_nowait(self):
        first, second = (self._l1, self._l2) if self._next_l1 else (self._l2, self._l1)
        try:
            event = first.get_nowait()
            lane = first
        except queue.Empty:
            event = second.get_nowait()
            lane = second
        self._next_l1 = lane is self._l2
        self._last_consumed = (lane, event)
        return event

    def get(self, *, timeout):
        deadline = time.monotonic() + timeout
        with self._available:
            while True:
                try:return self.get_nowait()
                except queue.Empty:
                    remaining=deadline-time.monotonic()
                    if remaining<=0 or self._closed:raise
                    # The empty check and wait share the producer lock: no lost
                    # wakeup between observing Empty and releasing the GIL.
                    self._available.wait(remaining)

    def task_done(self, *, requeue_gap=False):
        if self._last_consumed is None:
            raise ValueError('task_done without a preceding get')
        lane, event = self._last_consumed
        if requeue_gap and not isinstance(event, CallbackGap):
            raise ValueError('only a gap marker can be requeued')
        lane.task_done(event, requeue_gap=requeue_gap)
        self._last_consumed = None

    def qsize(self):
        return self._l1.qsize() + self._l2.qsize()

    def depths(self):
        return self._l1.qsize(), self._l2.qsize()

    def pending_gaps(self):
        return self._l1.pending_gap_count(), self._l2.pending_gap_count()

    def empty(self):
        return not self._l1.has_queued_work() and not self._l2.has_queued_work()

    def close(self):
        with self._available:
            self._closed=True
            self._available.notify_all()
            self._l1.close()
            self._l2.close()
