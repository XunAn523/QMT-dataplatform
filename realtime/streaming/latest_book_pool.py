"""Bounded shared latest-Book projection and per-connection fair views.

This is an isolated building block, not an SDK callback, Book fitter or WS
server. A dispatcher must retry/coalesce on ``pool busy`` outside the hot
source path; a gateway must own connection limits and send timeout handling.
"""

from dataclasses import dataclass
from threading import Lock


class PoolError(ValueError):
    """A snapshot or view operation cannot be safely completed."""


def _positive(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _symbol(value: object) -> bool:
    return isinstance(value, str) and 0 < len(value) <= 32 and value == value.strip()


@dataclass(frozen=True, slots=True)
class BookSnapshot:
    symbol: str
    generation: int
    sequence: int
    source_time_ns: int | None
    sdk_received_time_ns: int
    quality: str
    payload: bytes


class LatestBookPool:
    """Hold one immutable, bounded last-known snapshot for each symbol."""

    def __init__(self, *, max_symbols: int, max_bytes: int):
        if not _positive(max_symbols) or not _positive(max_bytes):
            raise PoolError('invalid capacity')
        self._max_symbols = max_symbols
        self._max_bytes = max_bytes
        self._bytes = 0
        self._generation: int | None = None
        self._books: dict[str, BookSnapshot] = {}
        self._lock = Lock()

    def activate_generation(self, generation: int) -> None:
        if not _positive(generation):
            raise PoolError('invalid generation')
        with self._lock:
            if self._generation is not None and generation <= self._generation:
                raise PoolError('generation must increase')
            self._generation = generation
            self._books.clear()
            self._bytes = 0

    def publish(self, item: BookSnapshot) -> bool:
        if not isinstance(item, BookSnapshot) or not _symbol(item.symbol):
            raise PoolError('invalid symbol or snapshot')
        if (not _positive(item.generation) or not _positive(item.sequence)
                or not _positive(item.sdk_received_time_ns)):
            raise PoolError('invalid snapshot identity or receipt time')
        if not isinstance(item.quality, str) or item.quality not in {'COMPLETE', 'PARTIAL'}:
            raise PoolError('invalid quality')
        if item.source_time_ns is None:
            if item.quality != 'PARTIAL':
                raise PoolError('missing source time cannot be complete')
        elif not _positive(item.source_time_ns):
            raise PoolError('invalid source time')
        if not isinstance(item.payload, bytes) or not item.payload:
            raise PoolError('payload must be immutable nonempty bytes')
        if not self._lock.acquire(blocking=False):
            raise PoolError('pool busy')
        try:
            if item.generation != self._generation:
                raise PoolError('snapshot generation is not active')
            old = self._books.get(item.symbol)
            if old is not None:
                if item.sequence < old.sequence:
                    return False
                if item.sequence == old.sequence:
                    if item != old:
                        raise PoolError('same sequence has conflicting snapshot')
                    return False
            new_bytes = self._bytes - (len(old.payload) if old else 0) + len(item.payload)
            if (old is None and len(self._books) >= self._max_symbols) or new_bytes > self._max_bytes:
                raise PoolError('pool capacity exceeded')
            self._books[item.symbol] = item
            self._bytes = new_bytes
            return True
        finally:
            self._lock.release()

    def get(self, symbol: str) -> BookSnapshot | None:
        if not _symbol(symbol):
            raise PoolError('invalid symbol')
        if not self._lock.acquire(blocking=False):
            raise PoolError('pool busy')
        try:
            return self._books.get(symbol)
        finally:
            self._lock.release()


class LatestBookView:
    """A single sender's bounded round-robin view; no network I/O is performed."""

    def __init__(self, pool: LatestBookPool, symbols: tuple[str, ...], *, max_symbols: int):
        if (not isinstance(pool, LatestBookPool) or not _positive(max_symbols)
                or not isinstance(symbols, tuple) or not symbols or len(symbols) > max_symbols
                or any(not _symbol(s) for s in symbols) or len(set(symbols)) != len(symbols)):
            raise PoolError('invalid view symbols')
        self._pool = pool
        self._symbols = symbols
        self._cursor = 0
        self._sent: dict[str, tuple[int, int]] = {}
        self._inflight: BookSnapshot | None = None

    def next_snapshot(self) -> BookSnapshot | None:
        if self._inflight is not None:
            raise PoolError('snapshot is in flight')
        for _ in self._symbols:
            symbol = self._symbols[self._cursor]
            self._cursor = (self._cursor + 1) % len(self._symbols)
            item = self._pool.get(symbol)
            if item is None or (item.generation, item.sequence) <= self._sent.get(symbol, (0, 0)):
                continue
            self._inflight = item
            return item
        return None

    def acknowledge(self, item: BookSnapshot) -> None:
        """Record a completed local send, not delivery to the remote consumer."""
        if item is not self._inflight or item is None:
            raise PoolError('snapshot does not match in-flight item')
        self._sent[item.symbol] = (item.generation, item.sequence)
        self._inflight = None

    def discard_unstarted(self, item: BookSnapshot) -> None:
        """Release an item which has not entered a network send, without marking sent."""
        if item is not self._inflight or item is None:
            raise PoolError('snapshot does not match in-flight item')
        self._inflight = None
