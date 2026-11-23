from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from realtime.intraday_quote_bars.snapshot_minute import MinuteError, MinuteFact, build_snapshot_minute


ZONE = ZoneInfo('Asia/Shanghai')
START = int(datetime(2026, 10, 30, 13, 4, tzinfo=ZONE).timestamp()) * 1_000_000_000
END = START + 60_000_000_000


def fact(seq, offset, price, volume, amount, *, generation=1, event_id=None):
    return MinuteFact(symbol='600900.SH', event_id=event_id or f'event-{seq}', event_time_ns=START + offset,
                      sequence=seq, generation=generation, price=Decimal(price),
                      cumulative_volume=Decimal(volume), cumulative_amount=Decimal(amount))


def build(facts, *, baseline=None, complete=True, start=START, end=END, close=False):
    return build_snapshot_minute(symbol='600900.SH', trading_date='2026-10-30',
                                 start_ns=start, end_ns=end, facts=facts, baseline=baseline,
                                 coverage_complete=complete, unit_contract='fixture-v1',
                                 include_closing_instant=close)


def test_known_baseline_produces_observed_ohlc_and_cumulative_difference():
    base = fact(1, -1, '10', '100', '1000')
    items = (fact(2, 1, '11', '110', '1110'), fact(3, 2, '9', '130', '1300'),
             fact(4, 3, '10', '150', '1500'))
    result = build(items, baseline=base)
    assert result.reasons == () and result.bar.quality == 'COMPLETE'
    assert (result.bar.open, result.bar.high, result.bar.low, result.bar.close) == tuple(map(Decimal, ['11', '11', '9', '10']))
    assert (result.bar.volume, result.bar.amount, result.bar.committed) == (Decimal('50'), Decimal('500'), False)


def test_missing_baseline_or_gap_is_never_marked_complete():
    result = build((fact(2, 1, '11', '110', '1110'),))
    assert result.bar.quality == 'PARTIAL' and result.bar.volume is None
    assert 'MISSING_BASELINE' in result.reasons
    base = fact(1, -1, '10', '100', '1000')
    result = build((fact(2, 1, '11', '110', '1110'),), baseline=base, complete=False)
    assert result.bar.quality == 'PARTIAL' and 'INPUT_GAP' in result.reasons


def test_repeated_id_is_idempotent_but_conflicting_id_is_rejected():
    one = fact(2, 1, '11', '110', '1110')
    base = fact(1, -1, '10', '100', '1000')
    assert build((one, one), baseline=base).bar.volume == Decimal('10')
    with pytest.raises(MinuteError, match='conflict'):
        build((one, replace(one, price=Decimal('12'))), baseline=base)


def test_counter_rollback_is_partial_and_does_not_fabricate_volume():
    base = fact(1, -1, '10', '100', '1000')
    result = build((fact(2, 1, '11', '90', '900'),), baseline=base)
    assert result.bar.quality == 'PARTIAL'
    assert result.bar.volume is None and result.bar.amount is None
    assert 'CUMULATIVE_ROLLBACK' in result.reasons


def test_empty_window_is_not_fabricated():
    result = build(())
    assert result.bar is None and result.reasons == ('NO_L1_FACTS',)


def test_ordinary_end_exclusive_and_close_end_inclusive():
    with pytest.raises(MinuteError, match='outside'):
        build((fact(2, END - START, '11', '110', '1110'),))
    close = int(datetime(2026, 10, 30, 15, 0, tzinfo=ZONE).timestamp()) * 1_000_000_000
    item = replace(fact(2, 1, '11', '110', '1110'), event_time_ns=close)
    base = replace(fact(1, -1, '10', '100', '1000'), event_time_ns=close - 60_000_000_001)
    assert build((item,), baseline=base, start=close - 60_000_000_000, end=close, close=True).bar.label_ns == close
    with pytest.raises(MinuteError, match='15:00'):
        build((item,), baseline=base, start=close - 60_000_000_000, end=close)


def test_auction_without_confirmed_trade_never_fabricates_open():
    start = int(datetime(2026, 10, 30, 9, 15, tzinfo=ZONE).timestamp()) * 1_000_000_000
    end = int(datetime(2026, 10, 30, 9, 30, tzinfo=ZONE).timestamp()) * 1_000_000_000
    item = replace(fact(2, 1, '11', '110', '1110'), event_time_ns=start + 1)
    result = build_snapshot_minute(symbol='600900.SH', trading_date='2026-10-30', start_ns=start,
                                   end_ns=end, facts=(item,), baseline=None, coverage_complete=True,
                                   unit_contract='fixture-v1', include_closing_instant=False)
    assert result.bar is None and result.reasons == ('AUCTION_UNVERIFIED',)


def test_wrong_symbol_and_generation_are_never_mixed():
    base = fact(1, -1, '10', '100', '1000')
    with pytest.raises(MinuteError, match='symbol'):
        build((replace(fact(2, 1, '11', '110', '1110'), symbol='603601.SH'),), baseline=base)
    with pytest.raises(MinuteError, match='generation'):
        build((fact(2, 1, '11', '110', '1110', generation=2),), baseline=base)


def test_unverified_unit_and_out_of_order_are_partial():
    base = fact(1, -1, '10', '100', '1000')
    items = (fact(2, 2, '11', '110', '1110'), fact(3, 1, '10', '105', '1050'))
    result = build(items, baseline=base)
    assert result.bar.quality == 'PARTIAL' and 'SOURCE_TIME_REORDERED' in result.reasons
    result = build_snapshot_minute(symbol='600900.SH', trading_date='2026-10-30',
                                   start_ns=START, end_ns=END, facts=(items[0],), baseline=base,
                                   coverage_complete=True, unit_contract='UNVERIFIED', include_closing_instant=False)
    assert result.bar.quality == 'PARTIAL' and result.bar.volume is None


def test_morning_baseline_is_not_assumed_valid_after_lunch():
    morning = int(datetime(2026, 10, 30, 11, 29, tzinfo=ZONE).timestamp()) * 1_000_000_000
    base = replace(fact(1, -1, '10', '100', '1000'), event_time_ns=morning)
    item = fact(2, 1, '11', '110', '1110')
    result = build((item,), baseline=base)
    assert result.bar.quality == 'PARTIAL' and result.bar.volume is None
    assert 'CROSS_SESSION_BASELINE_UNVERIFIED' in result.reasons
