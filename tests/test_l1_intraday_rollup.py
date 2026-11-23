from decimal import Decimal
from dataclasses import replace
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from realtime.intraday_quote_bars.rollup import MinuteBar, RollupError, build_rollup


MINUTE = 60_000_000_000
SH = ZoneInfo('Asia/Shanghai')
AM = int(datetime(2026, 10, 30, 9, 30, tzinfo=SH).timestamp()) * 1_000_000_000
PM = int(datetime(2026, 10, 30, 13, 0, tzinfo=SH).timestamp()) * 1_000_000_000


def bar(index, *, base=PM, committed=True, quality='COMPLETE', generation=1, volume='10'):
    price = Decimal(str(10 + index))
    return MinuteBar(
        symbol='600900.SH', trading_date='2026-10-30', label_ns=base + index * MINUTE,
        generation=generation, open=price, high=price + 1, low=price - 1,
        close=price + Decimal('0.5'), volume=Decimal(volume), amount=Decimal('100'),
        quality=quality, committed=committed, revision=1, unit_contract='fixture-unit-v1',
    )


def test_four_committed_history_plus_uncommitted_current_build_5m():
    result = build_rollup(start_ns=PM, period_minutes=5, history=tuple(bar(i) for i in range(1, 5)),
                          current=bar(5, committed=False), include_opening_auction=False)
    assert (result.open, result.high, result.low, result.close) == tuple(map(Decimal, ('11', '16', '10', '15.5')))
    assert (result.volume, result.amount, result.child_labels) == (Decimal('50'), Decimal('500'), tuple(PM + i * MINUTE for i in range(1, 6)))


def test_first_5m_includes_auction_once():
    result = build_rollup(start_ns=AM, period_minutes=5, history=tuple(bar(i, base=AM) for i in range(5)),
                          current=bar(5, base=AM, committed=False), include_opening_auction=True)
    assert result.open == Decimal('10')
    assert result.volume == Decimal('60')
    assert result.child_labels == tuple(AM + i * MINUTE for i in range(6))


@pytest.mark.parametrize('history', [tuple(bar(i) for i in (1, 2, 4)),
                                     (bar(1), bar(2), bar(3), bar(3)),
                                     (bar(1), bar(2), bar(3), bar(4, committed=False)),
                                     (bar(1), bar(2), bar(3), bar(4, quality='PARTIAL')),
                                     (bar(1), bar(2), bar(3), bar(4, generation=2))])
def test_incomplete_or_inconsistent_history_is_never_published(history):
    with pytest.raises(RollupError):
        build_rollup(start_ns=PM, period_minutes=5, history=history, current=bar(5, committed=False),
                     include_opening_auction=False)


@pytest.mark.parametrize('period', [5, 15, 30, 60])
def test_supported_period_uses_all_required_minutes(period):
    result = build_rollup(start_ns=PM, period_minutes=period,
                          history=tuple(bar(i) for i in range(1, period)),
                          current=bar(period, committed=False), include_opening_auction=False)
    assert len(result.child_labels) == period
    assert result.volume == Decimal(10 * period)


def test_partial_current_and_wrong_endpoint_fail_closed():
    history = tuple(bar(i) for i in range(1, 5))
    with pytest.raises(RollupError):
        build_rollup(start_ns=PM, period_minutes=5, history=history,
                     current=bar(5, quality='PARTIAL'), include_opening_auction=False)
    with pytest.raises(RollupError):
        build_rollup(start_ns=PM, period_minutes=5, history=history,
                     current=bar(6), include_opening_auction=False)


def test_cannot_attach_auction_to_afternoon_or_cross_lunch():
    with pytest.raises(RollupError):
        build_rollup(start_ns=PM, period_minutes=5,
                     history=tuple(bar(i) for i in range(5)), current=bar(5), include_opening_auction=True)
    with pytest.raises(RollupError):
        build_rollup(start_ns=AM + 115 * MINUTE, period_minutes=15,
                     history=tuple(bar(i, base=AM + 115 * MINUTE) for i in range(1, 15)),
                     current=bar(15, base=AM + 115 * MINUTE), include_opening_auction=False)


@pytest.mark.parametrize('change', [dict(source='L2_TRANSACTION'), dict(unit_contract='UNVERIFIED'),
                                    dict(amount=None), dict(trading_date='2026-10-29'),
                                    dict(unit_contract='other-unit'), dict(quality_scope='OFFICIAL')])
def test_unverified_or_mixed_provenance_never_builds_complete_rollup(change):
    history = tuple(bar(i) for i in range(1, 4)) + (replace(bar(4), **change),)
    with pytest.raises(RollupError):
        build_rollup(start_ns=PM, period_minutes=5, history=history,
                     current=bar(5, committed=False), include_opening_auction=False)
