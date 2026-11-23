from dataclasses import dataclass

import pytest

from realtime.streaming.isolated_source_lanes import LaneError, SourceLanes


@dataclass(frozen=True)
class Event:
    lane: str
    symbol: str
    feed: str
    sequence: int
    payload: bytes


def test_l1_full_does_not_stop_l2_and_gap_precedes_facts():
    lanes = SourceLanes(l1_items=2, l2_items=2, l1_bytes=20, l2_bytes=20, gap_keys=4)
    for i in range(1, 4):
        lanes.offer(Event('L1', 'A', 'tick', i, b'x'))
    assert lanes.offer(Event('L2', 'B', 'order', 1, b'y')) == 'PUBLISHED'
    l1 = lanes.drain('L1', limit=10)
    assert [(gap.symbol, gap.first, gap.last, gap.count) for gap in l1.gaps] == [('A', 1, 1, 1)]
    assert [item.sequence for item in l1.events] == [2, 3]
    assert [item.sequence for item in lanes.drain('L2', limit=10).events] == [1]


def test_l2_overflow_is_explicit_even_with_unrelated_symbol():
    lanes = SourceLanes(l1_items=2, l2_items=1, l1_bytes=20, l2_bytes=20, gap_keys=4)
    lanes.offer(Event('L2', 'A', 'order', 1, b'a'))
    lanes.offer(Event('L2', 'B', 'order', 2, b'b'))
    result = lanes.drain('L2', limit=1)
    assert result.gaps[0].symbol == 'A' and result.gaps[0].count == 1
    assert result.events[0].symbol == 'B'


def test_byte_overflow_and_gap_ledger_are_bounded_and_unreported_loss_is_visible():
    lanes = SourceLanes(l1_items=3, l2_items=3, l1_bytes=1, l2_bytes=3, gap_keys=1)
    lanes.offer(Event('L1', 'A', 'tick', 1, b'a'))
    lanes.offer(Event('L1', 'B', 'tick', 2, b'b'))
    lanes.offer(Event('L1', 'C', 'tick', 3, b'c'))
    result = lanes.drain('L1', limit=5)
    assert len(result.gaps) == 1 and result.unrecorded_loss == 1
    assert lanes.offer(Event('L1', 'A', 'tick', 4, b'too large')) == 'REJECTED_RECORDED_GAP'
    oversized = lanes.drain('L1', limit=5)
    assert oversized.gaps[0].first == oversized.gaps[0].last == 4


def test_contention_is_nonblocking_and_caller_is_told_to_raise_external_gap():
    lanes = SourceLanes(l1_items=1, l2_items=1, l1_bytes=1, l2_bytes=1, gap_keys=1)
    lanes._lanes['L1']._lock.acquire()
    try:
        assert lanes.offer(Event('L1', 'A', 'tick', 1, b'a')) == 'BUSY_EXTERNAL_GAP_REQUIRED'
        assert lanes.offer(Event('L2', 'B', 'order', 1, b'b')) == 'PUBLISHED'
    finally:
        lanes._lanes['L1']._lock.release()
