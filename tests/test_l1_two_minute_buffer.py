"""Safety contract for the bounded L1 minute-input staging buffer."""
import pytest

from realtime.intraday_quote_bars.two_minute_buffer import BufferError, L1Fact, TwoMinuteBuffer

MINUTE = 60_000_000_000


def fact(seq, minute, payload=b'x', symbol='600900.SH', generation=1):
    return L1Fact(symbol=symbol, generation=generation, sequence=seq,
                  source_time_ns=minute * MINUTE + 1, payload=payload)


def test_two_minute_window_drops_oldest_minute_first_and_records_gap():
    buf = TwoMinuteBuffer(max_items=3, max_bytes=100, generation=1)
    buf.advance(101)
    assert buf.offer(fact(1, 100))
    assert buf.offer(fact(2, 101))
    assert buf.offer(fact(3, 101))
    assert buf.offer(fact(4, 101))
    assert [f.sequence for f in buf.facts('600900.SH', 100)] == []
    assert [f.sequence for f in buf.facts('600900.SH', 101)] == [2, 3, 4]
    assert [(g.symbol, g.minute, g.dropped) for g in buf.gaps()] == [('600900.SH', 100, 1)]


def test_expected_window_expiry_is_reported_if_not_acknowledged():
    buf = TwoMinuteBuffer(max_items=4, max_bytes=100, generation=1)
    buf.advance(101)
    buf.offer(fact(1, 100))
    buf.advance(102)
    assert [(g.minute, g.dropped, g.reason) for g in buf.gaps()] == [(100, 1, 'window_expired')]


def test_commit_preserves_full_two_minute_window_and_allows_expiry_without_gap():
    buf = TwoMinuteBuffer(max_items=4, max_bytes=100, generation=1)
    buf.advance(101)
    buf.offer(fact(1, 100))
    buf.mark_committed('600900.SH', 100, generation=1, last_sequence=1)
    assert [item.sequence for item in buf.facts('600900.SH', 100)] == [1]
    buf.advance(102)
    assert buf.gaps() == ()


def test_late_fact_invalidates_commit_and_requires_persistence_retry():
    buf = TwoMinuteBuffer(max_items=4, max_bytes=100, generation=1)
    buf.advance(101)
    buf.offer(fact(1, 100))
    buf.mark_committed('600900.SH', 100, generation=1, last_sequence=1)
    buf.offer(fact(2, 100))
    buf.advance(102)
    assert [(g.minute, g.dropped, g.reason) for g in buf.gaps()] == [(100, 2, 'window_expired')]


def test_commit_rejects_stale_or_wrong_generation():
    buf = TwoMinuteBuffer(max_items=4, max_bytes=100, generation=1)
    buf.advance(101)
    buf.offer(fact(3, 100))
    with pytest.raises(BufferError): buf.mark_committed('600900.SH', 100, generation=1, last_sequence=2)
    with pytest.raises(BufferError): buf.mark_committed('600900.SH', 100, generation=2, last_sequence=3)


def test_byte_bound_and_eviction_of_current_minute_are_explicit():
    buf = TwoMinuteBuffer(max_items=8, max_bytes=3, generation=1)
    buf.advance(101)
    buf.offer(fact(1, 101, b'aa'))
    buf.offer(fact(2, 101, b'bb'))
    assert [f.sequence for f in buf.facts('600900.SH', 101)] == [2]
    assert buf.gaps()[0].reason == 'capacity'
    with pytest.raises(BufferError): buf.offer(fact(3, 101, b'aaaa'))


def test_future_old_duplicate_and_conflicting_identity_are_never_silently_accepted():
    buf = TwoMinuteBuffer(max_items=5, max_bytes=100, generation=1)
    buf.advance(101)
    original = fact(2, 101)
    assert buf.offer(original)
    assert not buf.offer(original)
    with pytest.raises(BufferError): buf.offer(fact(2, 101, b'different'))
    with pytest.raises(BufferError): buf.offer(fact(3, 102))
    with pytest.raises(BufferError): buf.offer(fact(4, 99))
    with pytest.raises(BufferError): buf.offer(fact(5, 101, generation=2))
    with pytest.raises(BufferError): buf.advance(100)


def test_gap_ledger_is_bounded_and_reports_overflow():
    buf = TwoMinuteBuffer(max_items=1, max_bytes=10, generation=1, max_gap_keys=1)
    buf.advance(101)
    buf.offer(fact(1, 101, symbol='A'))
    buf.offer(fact(2, 101, symbol='B'))
    buf.offer(fact(3, 101, symbol='C'))
    assert len(buf.gaps()) == 1
    assert buf.unrecorded_gap_events == 1


def test_late_previous_minute_does_not_evict_newer_minute():
    buf = TwoMinuteBuffer(max_items=1, max_bytes=10, generation=1)
    buf.advance(101)
    buf.offer(fact(1, 101))
    assert not buf.offer(fact(2, 100))
    assert [item.sequence for item in buf.facts('600900.SH', 101)] == [1]
    assert [(gap.minute, gap.reason) for gap in buf.gaps()] == [(100, 'capacity')]


def test_exact_1500_source_time_is_attributed_to_last_regular_minute():
    from datetime import datetime
    from zoneinfo import ZoneInfo
    close = int(datetime(2026, 10, 29, 15, 0, tzinfo=ZoneInfo('Asia/Shanghai')).timestamp()) * 1_000_000_000
    close_minute = close // MINUTE
    buf = TwoMinuteBuffer(max_items=3, max_bytes=10, generation=1)
    buf.advance(close_minute)
    item = L1Fact(symbol='600900.SH', generation=1, sequence=1, source_time_ns=close, payload=b'x')
    assert buf.offer(item)
    assert buf.facts('600900.SH', close_minute - 1) == (item,)
    assert buf.facts('600900.SH', close_minute) == ()
