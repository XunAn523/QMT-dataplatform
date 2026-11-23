"""Price-only rules; volume/amount policy is deliberately separate."""
from dataclasses import replace
from decimal import Decimal

import pytest

from realtime.intraday_quote_bars.l1_wal_minute_build import carry_forward_prices
from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
from realtime.split_runtime.protocol import NS, timestamp
from realtime.tests.runtime.test_l1_wal_minute_build import event


@pytest.mark.parametrize('hour,minute', [(9,30),(10,18),(13,0),(13,49),(14,59)])
def test_empty_regular_minute_uses_last_actual_price(hour,minute):
    start=timestamp('2026-11-13',hour,minute)
    before=start-17*NS if hour!=13 or minute!=0 else timestamp('2026-11-13',11,29,43)
    fact=project_l1_snapshot(event(start,offset_ms=(before-start)//1_000_000,seq=4,
        price=29.89,volume=100,amount=298900)).fact
    assert carry_forward_prices(baseline=fact,symbol=fact.symbol,start_ns=start,
        end_ns=start+60*NS,generation=fact.generation)==(Decimal('29.89'),)*4


@pytest.mark.parametrize('failure',['missing','foreign_symbol','old_day','future','other_generation','lunch','after_close'])
def test_missing_or_inapplicable_last_price_is_not_invented(failure):
    start=timestamp('2026-11-13',13,2)
    fact=project_l1_snapshot(event(start,offset_ms=-6000,seq=4,price=29.89,volume=100,amount=298900)).fact
    symbol=fact.symbol
    generation=fact.generation
    if failure=='missing':fact=None
    elif failure=='foreign_symbol':fact=replace(fact,symbol='000001.SZ')
    elif failure=='old_day':fact=replace(fact,event_time_ns=timestamp('2026-11-12',14,59))
    elif failure=='future':fact=replace(fact,event_time_ns=start+NS)
    elif failure=='other_generation':generation+=1
    elif failure=='lunch':start=timestamp('2026-11-13',12,0)
    elif failure=='after_close':start=timestamp('2026-11-13',15,0)
    assert carry_forward_prices(baseline=fact,symbol=symbol,start_ns=start,
        end_ns=start+60*NS,generation=generation) is None
