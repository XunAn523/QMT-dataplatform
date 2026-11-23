"""Single-event-loop immutable-byte queue. Terminal loss is explicit and sticky."""
from collections import deque
from threading import get_ident

from realtime.runtime.book_capacity import integer


class BoundedBookQueue:
    def __init__(self, *, max_items, max_bytes, max_age_ns):
        for key, value in (("items",max_items),("bytes",max_bytes),("age",max_age_ns)):
            integer(value,key,minimum=1)
        if max_items > 65536 or max_bytes > 64*1024**2 or max_age_ns > 10**9:
            raise ValueError("book_queue_budget")
        self.max_items, self.max_bytes, self.max_age_ns = max_items, max_bytes, max_age_ns
        self._owner = get_ident()
        self._values = deque()
        self._bytes = self.offered = self.completed = self.rejected = self.lost = 0
        self.peak_items = self.peak_bytes = 0
        self.failure = None
        self._last_now = 0

    def _check(self, now_ns):
        if get_ident() != self._owner:
            raise RuntimeError("book_queue_single_owner_required")
        integer(now_ns,"queue_clock",minimum=1)
        if now_ns < self._last_now:
            self.fail("clock_regression")
            raise ValueError("queue_clock_regression")
        self._last_now = now_ns
        if self._values and now_ns-self._values[0][0] >= self.max_age_ns:
            self.fail("max_age")

    def fail(self, reason):
        if get_ident() != self._owner:
            raise RuntimeError("book_queue_single_owner_required")
        if self.failure is None:
            self.failure = reason
            self.lost += len(self._values)
            self._values.clear()
            self._bytes = 0

    def offer(self, value, *, entered_ns, now_ns):
        if not isinstance(value, bytes):
            raise ValueError("immutable_bytes_required")
        integer(entered_ns,"entered_ns",minimum=1)
        if entered_ns > now_ns:
            raise ValueError("queue_future_timestamp")
        self._check(now_ns)
        self.offered += 1
        reason = (self.failure or ("max_age" if now_ns-entered_ns >= self.max_age_ns else
                  "max_items" if len(self._values) >= self.max_items else
                  "max_bytes" if self._bytes+len(value) > self.max_bytes else None))
        if reason:
            self.fail(reason)
            self.rejected += 1
            self.lost += 1
            return False
        self._values.append((entered_ns,value))
        self._bytes += len(value)
        self.peak_items = max(self.peak_items,len(self._values))
        self.peak_bytes = max(self.peak_bytes,self._bytes)
        return True

    def take(self, *, now_ns):
        self._check(now_ns)
        if not self._values or self.failure:
            return None
        _,value = self._values.popleft()
        self._bytes -= len(value)
        self.completed += 1
        return value

    def snapshot(self, *, now_ns):
        self._check(now_ns)
        return dict(items=len(self._values),bytes=self._bytes,
                    oldest_age_ns=now_ns-self._values[0][0] if self._values else 0,
                    peak_items=self.peak_items,peak_bytes=self.peak_bytes,
                    offered=self.offered,completed=self.completed,rejected=self.rejected,
                    lost_lower_bound=self.lost,failure=self.failure)
