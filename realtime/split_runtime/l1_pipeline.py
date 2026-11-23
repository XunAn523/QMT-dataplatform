"""L1 ordered bounded handoff, distinct from public latest-value coalescing."""
from collections import deque
from threading import Condition
import time


class BoundedFIFO:
    def __init__(self, *, max_items, max_bytes):
        if type(max_items) is not int or type(max_bytes) is not int or min(max_items, max_bytes) <= 0:
            raise ValueError('positive FIFO budgets required')
        self._limit, self._byte_limit = max_items, max_bytes
        self._condition = Condition()
        self._queue, self._bytes, self._closed = deque(), 0, False
        self._peak_items = self._peak_bytes = self._rejected = self._wait_max = 0
        self._discarded = 0

    def offer(self, value, *, size):
        if type(size) is not int or size <= 0:
            raise ValueError('serialized footprint required')
        with self._condition:
            if self._closed or len(self._queue) >= self._limit or self._bytes + size > self._byte_limit:
                self._rejected += 1
                return False
            self._queue.append((value, size, time.monotonic_ns()))
            self._bytes += size
            self._peak_items = max(self._peak_items, len(self._queue))
            self._peak_bytes = max(self._peak_bytes, self._bytes)
            self._condition.notify()
            return True

    def take(self, timeout=0):
        with self._condition:
            if not self._queue and not self._closed and timeout:
                self._condition.wait(timeout)
            if not self._queue:
                return None
            value, size, enqueued = self._queue.popleft()
            self._bytes -= size
            self._wait_max = max(self._wait_max, time.monotonic_ns() - enqueued)
            return value

    def metrics(self):
        with self._condition:
            return dict(items=len(self._queue), bytes=self._bytes, peak_items=self._peak_items,
                peak_bytes=self._peak_bytes, rejected_total=self._rejected, wait_max_ns=self._wait_max,
                discarded_total=self._discarded,
                oldest_age_ns=time.monotonic_ns() - self._queue[0][2] if self._queue else 0)

    def take_ready(self, *, max_items, max_bytes, predicate=lambda value: True):
        """Only adjacent entries already present; no waiting or reordering."""
        if max_items < 0 or max_bytes < 0:
            raise ValueError('nonnegative ready bounds required')
        result, used = [], 0
        with self._condition:
            while self._queue and len(result) < max_items:
                value, size, enqueued = self._queue[0]
                if used + size > max_bytes or not predicate(value):
                    break
                self._queue.popleft()
                self._bytes -= size
                used += size
                self._wait_max = max(self._wait_max, time.monotonic_ns() - enqueued)
                result.append(value)
        return result

    def discard_pending(self):
        with self._condition:
            result=dict(items=len(self._queue),bytes=self._bytes)
            self._discarded+=len(self._queue)
            self._queue.clear();self._bytes=0
            return result

    def close(self):
        with self._condition:
            self._closed = True
            self._condition.notify_all()
