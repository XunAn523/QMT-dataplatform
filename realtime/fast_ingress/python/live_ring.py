"""Dependency-free bounded nonblocking single-producer primitives."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Generic, TypeVar


T = TypeVar("T")


class LiveBusError(ValueError):
    """A live-bus capacity or ownership contract is invalid."""


@dataclass(frozen=True)
class LiveRingSnapshot:
    capacity: int
    depth: int
    high_watermark: int
    published_total: int
    consumed_total: int
    overflow_total: int
    first_overflow_sequence: int | None
    last_overflow_sequence: int | None


class SpscLiveRing(Generic[T]):
    """A fixed-capacity SPSC ring whose producer never waits."""

    __slots__ = (
        "_capacity", "_mask", "_slots", "_head", "_tail", "_high_watermark",
        "_published_total", "_consumed_total", "_overflow_total",
        "_first_overflow_sequence", "_last_overflow_sequence",
    )

    def __init__(self, capacity: int) -> None:
        if capacity <= 0 or capacity & (capacity - 1):
            raise LiveBusError("live ring capacity must be a positive power of two")
        self._capacity = capacity
        self._mask = capacity - 1
        self._slots: list[T | None] = [None] * capacity
        self._head = 0
        self._tail = 0
        self._high_watermark = 0
        self._published_total = 0
        self._consumed_total = 0
        self._overflow_total = 0
        self._first_overflow_sequence: int | None = None
        self._last_overflow_sequence: int | None = None

    @property
    def capacity(self) -> int:
        return self._capacity

    @property
    def depth(self) -> int:
        """Current queue depth without allocating an observability snapshot."""
        return self._head - self._tail

    def try_publish(self, value: T, *, sequence: int) -> bool:
        if sequence <= 0:
            raise LiveBusError("live publication sequence must be positive")
        head = self._head
        if head - self._tail >= self._capacity:
            self._overflow_total += 1
            if self._first_overflow_sequence is None:
                self._first_overflow_sequence = sequence
            self._last_overflow_sequence = sequence
            return False
        self._slots[head & self._mask] = value
        self._head = head + 1
        self._published_total += 1
        depth = self._head - self._tail
        if depth > self._high_watermark:
            self._high_watermark = depth
        return True

    def try_consume(self) -> T | None:
        tail = self._tail
        if tail == self._head:
            return None
        index = tail & self._mask
        value = self._slots[index]
        self._slots[index] = None
        self._tail = tail + 1
        self._consumed_total += 1
        if value is None:
            raise LiveBusError("live ring slot was unexpectedly empty")
        return value

    def try_peek(self) -> T | None:
        tail = self._tail
        if tail == self._head:
            return None
        value = self._slots[tail & self._mask]
        if value is None:
            raise LiveBusError("live ring slot was unexpectedly empty")
        return value

    def drain(self, *, max_items: int) -> tuple[T, ...]:
        if max_items <= 0:
            raise LiveBusError("live ring drain bound must be positive")
        items: list[T] = []
        while len(items) < max_items:
            item = self.try_consume()
            if item is None:
                break
            items.append(item)
        return tuple(items)

    def snapshot(self) -> LiveRingSnapshot:
        return LiveRingSnapshot(
            self._capacity,
            self._head - self._tail,
            self._high_watermark,
            self._published_total,
            self._consumed_total,
            self._overflow_total,
            self._first_overflow_sequence,
            self._last_overflow_sequence,
        )


@dataclass(frozen=True)
class FanoutPublishResult:
    accepted: tuple[str, ...]
    rejected: tuple[str, ...]


class NonBlockingFanout(Generic[T]):
    """Fan out without allowing one full branch to reject another branch."""

    __slots__ = ("_branches",)

    def __init__(self, branches: dict[str, SpscLiveRing[T]]) -> None:
        if not branches or any(not name for name in branches):
            raise LiveBusError("live fanout requires named branches")
        self._branches = dict(branches)

    def try_publish(self, value: T, *, sequence: int) -> FanoutPublishResult:
        accepted: list[str] = []
        rejected: list[str] = []
        for name, ring in self._branches.items():
            target = accepted if ring.try_publish(value, sequence=sequence) else rejected
            target.append(name)
        return FanoutPublishResult(tuple(accepted), tuple(rejected))

    def branch(self, name: str) -> SpscLiveRing[T]:
        try:
            return self._branches[name]
        except KeyError as error:
            raise LiveBusError("unknown live fanout branch") from error


__all__ = [
    "FanoutPublishResult", "LiveBusError", "LiveRingSnapshot",
    "NonBlockingFanout", "SpscLiveRing",
]
