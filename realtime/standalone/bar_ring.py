"""Shared bounded publication history for live Bar sessions."""

from collections import deque
from itertools import islice


class BarRing:
    # GatewayPool holds its lock across all accesses.
    def __init__(self, max_rows=2048, max_bytes=4 * 1024 * 1024):
        self.rows = deque()
        self.max_rows, self.max_bytes = max_rows, max_bytes
        self.size = self.sequence = self.floor = 0

    def append(self, key, item):
        self.sequence += 1
        self.rows.append((key, item))
        self.size += len(item[2])
        while len(self.rows) > self.max_rows or self.size > self.max_bytes:
            self.size -= len(self.rows.popleft()[1][2])
            self.floor += 1

    def after(self, cursor, symbols, periods):
        if cursor < self.floor:
            return cursor, [], True
        rows = list(islice(self.rows, cursor - self.floor, cursor - self.floor + 64))
        return cursor + len(rows), [(key, value) for key, value in rows
                                    if key[1] in symbols and key[2] in periods], False

    def clear(self):
        self.rows.clear()
        self.floor, self.size = self.sequence, 0
