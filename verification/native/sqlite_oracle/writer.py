"""Bounded single-stream journal writer kept off the fitting thread."""

import sqlite3
import time
from collections import deque
from threading import Condition, Thread

from realtime.fit_archive.records import MAX_BYTES, MAX_ROWS, ArchiveError, IntegrityError, canonical, gap


class AsyncJournal:
    def __init__(self, local, meta, *, capacity=2048, byte_budget=32 * 1024 * 1024,
                 group_seconds=0.02, start=0):
        if capacity <= 0 or byte_budget <= 0 or not 0 < group_seconds <= 1 or start < 0:
            raise ValueError("invalid writer limits")
        self.local, self.meta = local, meta
        self.capacity, self.byte_budget = capacity, byte_budget
        self.group_seconds = group_seconds
        self.generated = self.durable = start
        self.queue, self.bytes = deque(), 0
        self.missing = None
        self.gap_count = 0
        self.backpressure_count = 0
        self.peak_items = self.peak_bytes = self.peak_pending_span = 0
        self.error = None
        self.closing = self.stopping = False
        self.changed = Condition()
        self.thread = Thread(target=self._run, name="qmt-fit-journal", daemon=True)
        self.thread.start()

    def offer(self, row):
        size = len(canonical(row)) + 1
        with self.changed:
            if self.closing or row["stream"] != self.meta or row["seq"] != self.generated + 1:
                raise ValueError("writer requires a contiguous open stream")
            self.generated = row["end"]
            if (self.missing or len(self.queue) >= self.capacity or self.bytes + size > self.byte_budget
                    or size + 2 > MAX_BYTES):
                first = self.missing[0] if self.missing else row["seq"]
                self.missing = first, row["end"]
                self.gap_count += row["end"] - row["seq"] + 1
                self.changed.notify()
                return False
            self.queue.append((row, size))
            self.bytes += size
            self.changed.notify()
            return True

    def offer_required(self, row, timeout=5):
        """Wait for admission; a rejected row never advances the generated cursor."""
        size = len(canonical(row)) + 1
        if size + 2 > MAX_BYTES or size > self.byte_budget:
            raise ArchiveError("required archive row exceeds its resource budget")
        deadline = time.monotonic() + timeout
        with self.changed:
            if self.closing or row["stream"] != self.meta or row["seq"] != self.generated + 1:
                raise ValueError("writer requires a contiguous open stream")
            while self.missing or len(self.queue) >= self.capacity or self.bytes + size > self.byte_budget:
                self.backpressure_count += 1
                remaining = deadline - time.monotonic()
                if remaining <= 0 or self.closing or self.stopping or not self.thread.is_alive():
                    raise ArchiveError("required archive admission deadline or writer failure")
                self.changed.wait(min(remaining, .05))
            if self.stopping or not self.thread.is_alive():
                raise ArchiveError("required archive writer unavailable")
            self.queue.append((row, size))
            self.bytes += size
            self.generated = row["end"]
            self.changed.notify_all()
            self.peak_items = max(self.peak_items, len(self.queue))
            self.peak_bytes = max(self.peak_bytes, self.bytes)
            self.peak_pending_span = max(self.peak_pending_span, self.generated - self.durable)
            return True

    def health(self, *, required=False):
        with self.changed:
            return dict(generated=self.generated, local_durable=self.durable, dropped=self.gap_count,
                        **({"backpressure_count": self.backpressure_count,
                            "peak_queued_records": self.peak_items, "peak_queued_bytes": self.peak_bytes,
                            "peak_pending_sequence_span": self.peak_pending_span} if required else {}),
                        archive_health="DEGRADED" if self.gap_count or self.error else "OK", error=self.error)

    def _take(self):
        with self.changed:
            self.changed.wait_for(lambda: self.queue or self.missing or self.closing)
            if len(self.queue) < MAX_ROWS and not self.missing and not self.closing:
                self.changed.wait_for(lambda: len(self.queue) >= MAX_ROWS or self.missing or self.closing,
                                      timeout=self.group_seconds)
            rows, used = [], 2
            while self.queue and len(rows) < MAX_ROWS and used + self.queue[0][1] <= MAX_BYTES:
                row, size = self.queue.popleft()
                self.bytes -= size
                used += size
                rows.append(row)
            if not rows and self.missing:
                rows = [gap(self.meta, *self.missing, "ARCHIVE_QUEUE_OVERFLOW")]
                self.missing = None
            self.changed.notify_all()
            return rows

    def _run(self):
        while rows := self._take():
            while True:
                try:
                    self.local.append(rows)
                except (OSError, ArchiveError, sqlite3.OperationalError) as exc:
                    with self.changed:
                        self.error = str(exc)
                        if self.stopping or isinstance(exc, IntegrityError):
                            return
                        self.changed.wait_for(lambda: self.stopping, timeout=0.25)
                        if self.stopping:
                            return
                else:
                    with self.changed:
                        self.durable = rows[-1]["end"]
                        self.error = None
                    break

    def close(self, timeout=30):
        """Drain or report an unsealed tail without advancing its durable receipt."""
        deadline = time.monotonic() + timeout
        with self.changed:
            self.closing = True
            self.changed.notify_all()
        self.thread.join(max(0, deadline - time.monotonic()))
        with self.changed:
            if self.thread.is_alive() or self.generated != self.durable:
                self.stopping = True
                self.changed.notify_all()
                raise ArchiveError(f"journal close left an unknown tail: {self.error or 'deadline'}")
        if self.durable:
            self.local.seal(self.meta["run"], self.meta["shard"], self.durable)
