from __future__ import annotations

import ast
from pathlib import Path

import pytest

from realtime.runtime.live_bus import LiveBusError, NonBlockingFanout, SpscLiveRing


def test_spsc_ring_is_bounded_fifo_and_reports_overflow_range() -> None:
    ring = SpscLiveRing[str](4)
    assert ring.depth == 0
    assert all(ring.try_publish(str(sequence), sequence=sequence) for sequence in range(1, 5))
    assert ring.depth == 4
    assert not ring.try_publish("5", sequence=5)
    assert not ring.try_publish("6", sequence=6)
    assert ring.try_peek() == "1"
    assert ring.drain(max_items=10) == ("1", "2", "3", "4")
    assert ring.depth == 0
    snapshot = ring.snapshot()
    assert snapshot.depth == 0
    assert snapshot.high_watermark == 4
    assert snapshot.published_total == 4
    assert snapshot.consumed_total == 4
    assert snapshot.overflow_total == 2
    assert snapshot.first_overflow_sequence == 5
    assert snapshot.last_overflow_sequence == 6


def test_fanout_never_lets_a_full_branch_reject_an_independent_branch() -> None:
    slow = SpscLiveRing[int](1)
    fast = SpscLiveRing[int](2)
    fanout = NonBlockingFanout({"slow": slow, "fast": fast})
    assert fanout.try_publish(1, sequence=1).rejected == ()
    result = fanout.try_publish(2, sequence=2)
    assert result.accepted == ("fast",)
    assert result.rejected == ("slow",)
    assert fast.drain(max_items=2) == (1, 2)
    assert slow.drain(max_items=1) == (1,)


def test_invalid_capacity_or_sequence_is_rejected_without_mutation() -> None:
    with pytest.raises(LiveBusError):
        SpscLiveRing[int](3)
    ring = SpscLiveRing[int](2)
    with pytest.raises(LiveBusError):
        ring.try_publish(1, sequence=0)
    assert ring.snapshot().published_total == 0


def test_hot_live_bus_imports_no_blocking_or_persistence_modules() -> None:
    path = Path(__file__).parents[2] / "fast_ingress" / "python" / "live_ring.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    imported = {
        alias.name.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    }
    imported.update(
        node.module.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module
    )
    assert imported.isdisjoint(
        {"asyncio", "multiprocessing", "os", "pathlib", "queue", "socket", "sqlite3", "threading"}
    )
