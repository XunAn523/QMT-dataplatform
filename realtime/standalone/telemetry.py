"""Bounded monotonic measurements, kept separate from market source time."""

from math import ceil
from threading import Lock


class Histogram:
    """Log2 nanosecond bins. Report percentile upper bounds and exact maximum."""

    def __init__(self):
        self.lock = Lock()
        self.buckets = [0] * 64
        self.count = self.maximum = 0

    def observe(self, value):
        with self.lock:
            bucket = min(max(0, value).bit_length(), len(self.buckets) - 1)
            self.buckets[bucket] += 1
            self.count += 1
            self.maximum = max(self.maximum, value)

    def snapshot(self):
        with self.lock:
            count, maximum, buckets = self.count, self.maximum, tuple(self.buckets)
        result = {"count": count, "max_ns": maximum}
        for label, q in (("50", .5), ("99", .99), ("999", .999)):
            rank = ceil(count * q)
            number = 0
            value = None
            if rank:
                for index, amount in enumerate(buckets):
                    number += amount
                    if number >= rank:
                        value = min(maximum, (1 << index) - 1) if index < len(buckets)-1 else maximum
                        break
            result["p" + label + "_upper_ns"] = value
        return result
