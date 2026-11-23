"""The 2026-11-20 zero-volume price contract, independent of production I/O."""
from dataclasses import replace
from decimal import Decimal

import pytest

from realtime.intraday_quote_bars.rollup import build_rollup
from tests.test_l1_snapshot_minute import START, END, build, fact


def test_zero_deltas_flatten_to_latest_source_price_even_with_nonzero_totals():
    baseline = fact(1, -1, '9', '100', '1000')
    result = build((fact(2, 1, '10', '100', '1000'),
                    fact(3, 2, '12', '100', '1000'),
                    fact(4, 3, '11', '100', '1000')), baseline=baseline)
    bar = result.bar
    assert result.reasons == () and bar.quality == 'COMPLETE'
    assert (bar.open, bar.high, bar.low, bar.close) == (Decimal('11'),) * 4
    assert (bar.volume, bar.amount) == (Decimal(0), Decimal(0))


@pytest.mark.parametrize('volume,amount', [('101', '1000'), ('100', '1001')])
def test_one_sided_counter_delta_is_partial_not_confirmed_zero(volume, amount):
    result = build((fact(2, 1, '11', volume, amount),),
                   baseline=fact(1, -1, '10', '100', '1000'))
    assert result.bar.quality == 'PARTIAL'
    assert result.bar.volume is None and result.bar.amount is None
    assert 'CUMULATIVE_INCONSISTENT' in result.reasons


@pytest.mark.parametrize('period', [5, 15, 30, 60])
def test_zero_volume_higher_periods_keep_normal_ohlc_aggregation(period):
    children = []
    for index in range(period):
        price = ('10', '11', '12', '11', '13')[index % 5]
        baseline = fact(1, -1, '9', '100', '1000')
        bar = build((fact(2, 1, '20', '100', '1000'),
                     fact(3, 2, price, '100', '1000')), baseline=baseline).bar
        children.append(replace(bar, label_ns=END + index * 60_000_000_000,
                                committed=index != period - 1))
    # START is 13:04; move the pure fixture window onto the 13:00 boundary.
    shift = 4 * 60_000_000_000
    children = [replace(bar, label_ns=bar.label_ns-shift) for bar in children]
    result = build_rollup(start_ns=START-shift, period_minutes=period,
        history=tuple(children[:-1]), current=children[-1], include_opening_auction=False)
    assert (result.open, result.high, result.low, result.close) == tuple(map(Decimal, ('10', '13', '10', '13')))
    assert (result.volume, result.amount) == (Decimal(0), Decimal(0))
