from dataclasses import replace
from decimal import Decimal

import pytest

from realtime.intraday_quote_bars.l1_minute_commit import make_minute_row, MinuteWriteError
from realtime.intraday_quote_bars.rollup import build_rollup, RollupError
from realtime.intraday_quote_bars.l1_committed_history import CommittedHistory
from realtime.split_runtime.protocol import bar_document
from realtime.tests.runtime.test_l1_minute_commit import bar

SCOPE='L1_SNAPSHOTS_WITH_CARRY_FORWARD'
POLICY='last_l1_price_zero_quantity.v1'


def carried(index,**changes):
    value=replace(bar(index,committed=False),open=Decimal('19.5'),high=Decimal('19.5'),
        low=Decimal('19.5'),close=Decimal('19.5'),volume=Decimal(0),amount=Decimal(0),quality_scope=SCOPE)
    return replace(value,**changes)


def test_filled_minute_is_persisted_and_identified_in_public_payload():
    value=carried(2)
    row=make_minute_row(value,session_id='s1',written_at_utc_ns=1)
    assert row['quality_scope']==SCOPE
    assert row['volume']==row['amount']=='0'
    message=bar_document(value,'1m')
    assert message['contains_carry_forward'] is True
    assert message['fill_policy']==POLICY
    assert message['open']==message['high']==message['low']==message['close']==19.5


def test_mixed_observed_and_filled_children_roll_up_with_persisted_marker():
    children=[bar(i,committed=False) for i in range(1,5)]
    children[1]=carried(2)
    rows=[make_minute_row(x,session_id='s1',written_at_utc_ns=1) for x in children]
    class Backend:
        def read_versions(self,key,labels):return rows
    current=bar(5,committed=False)
    history=CommittedHistory(Backend(),session_id='s1')(period=5,current=current)
    result=build_rollup(start_ns=current.label_ns-5*60_000_000_000,period_minutes=5,
        history=history,current=current,include_opening_auction=False)
    assert result.quality_scope==SCOPE
    assert result.volume==40 and result.amount==400 and result.high==Decimal('19.5')
    assert bar_document(result,'5m')['contains_carry_forward'] is True
    assert bar_document(result,'5m')['fill_policy']==POLICY


def test_http_recovery_preserves_fill_marker_for_1m_and_higher_periods():
    from realtime.split_runtime.gateway_service import restore_bars
    values=[bar(i,committed=False) for i in range(1,6)]
    values[1]=carried(2)
    rows=[make_minute_row(x,session_id='s1',written_at_utc_ns=1) for x in values]
    class Backend:
        def read_day_versions(self,*,day,symbol,labels):
            return [r for r in rows if r['label_ns'] in labels]
    minutes=restore_bars({},Backend(),'2026-10-30','600900.SH','1m',20)['bars']
    assert len(minutes)==5
    assert [x for x in minutes if x['contains_carry_forward']][0]['bar_label_ns']==values[1].label_ns
    higher=restore_bars({},Backend(),'2026-10-30','600900.SH','5m',20)['bars']
    assert len(higher)==1 and higher[0]['fill_policy']==POLICY
    assert higher[0]['contains_carry_forward'] and higher[0]['volume']==40


@pytest.mark.parametrize('changes',[dict(volume=Decimal(1)),dict(amount=Decimal(1)),dict(high=Decimal(20))])
def test_carry_marker_cannot_hide_nonflat_or_nonzero_minute(changes):
    value=carried(2,**changes)
    with pytest.raises(MinuteWriteError):make_minute_row(value,session_id='s1',written_at_utc_ns=1)
    with pytest.raises(RollupError):
        build_rollup(start_ns=bar(0,committed=False).label_ns,period_minutes=5,
            history=(bar(1,committed=True),replace(value,committed=True),bar(3,committed=True),bar(4,committed=True)),
            current=bar(5,committed=False),include_opening_auction=False)
