"""Bounded, consumer-side last-record projection of complete L2 callback batches.

This is an isolated building block: it is not a Book input, WS endpoint, SDK
subscription or production service. The caller is responsible for validating
batch completeness and extracting the final record's source timestamp.
"""

from dataclasses import dataclass
from threading import Lock


class PoolError(ValueError):
    """A record cannot be safely admitted to this projection."""


@dataclass(frozen=True, slots=True)
class LatestRecord:
    symbol: str
    feed: str
    generation: int
    callback_sequence: int
    source_time_ns: int
    record: bytes
    original_batch_size: int


def _positive_int(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise PoolError(f'{name} must be a positive integer')
    return value


class LatestL2RecordPool:
    """Keep at most one original record per symbol/feed with explicit bounds."""

    def __init__(self, *, max_entries: int, max_bytes: int):
        self._max_entries = _positive_int(max_entries, 'max_entries')
        self._max_bytes = _positive_int(max_bytes, 'max_bytes')
        self._entries: dict[tuple[str, str], LatestRecord] = {}
        self._bytes = 0
        self._generation: int | None = None
        self._lock = Lock()

    def activate_generation(self, generation: int) -> None:
        generation = _positive_int(generation, 'generation')
        with self._lock:
            if self._generation is not None and generation <= self._generation:
                raise PoolError('generation must increase')
            self._generation = generation

    def offer_batch(self, *, symbol: str, feed: str, generation: int,
                    callback_sequence: int, source_time_ns: int,
                    records: tuple[bytes, ...]) -> bool:
        if (not isinstance(symbol, str) or not symbol or len(symbol) > 32
                or symbol != symbol.strip()):
            raise PoolError('symbol must be nonempty canonical text')
        if feed not in {'l2_order', 'l2_transaction'}:
            raise PoolError('unsupported feed')
        generation = _positive_int(generation, 'generation')
        callback_sequence = _positive_int(callback_sequence, 'callback_sequence')
        source_time_ns = _positive_int(source_time_ns, 'source_time_ns')
        if not isinstance(records, tuple) or not records or not all(
            isinstance(value, bytes) and value for value in records
        ):
            raise PoolError('records must be a complete nonempty tuple of bytes')
        record = records[-1]
        candidate = LatestRecord(symbol, feed, generation, callback_sequence,
                                 source_time_ns, record, len(records))
        key = (symbol, feed)
        with self._lock:
            if generation != self._generation:
                raise PoolError('generation is not active')
            previous = self._entries.get(key)
            if previous is not None:
                if (generation == previous.generation
                        and callback_sequence == previous.callback_sequence):
                    if candidate != previous:
                        raise PoolError('same identity has conflicting batch data')
                    return False
                old_key = (previous.source_time_ns, previous.generation, previous.callback_sequence)
                new_key = (source_time_ns, generation, callback_sequence)
                if new_key < old_key:
                    return False
            next_size = self._bytes - (len(previous.record) if previous else 0) + len(record)
            if (previous is None and len(self._entries) >= self._max_entries) or next_size > self._max_bytes:
                raise PoolError('capacity exceeded')
            self._entries[key] = candidate
            self._bytes = next_size
            return True

    def get(self, symbol: str, feed: str) -> LatestRecord | None:
        with self._lock:
            return self._entries.get((symbol, feed))
