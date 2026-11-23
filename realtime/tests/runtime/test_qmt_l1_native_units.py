"""User-approved native quantities; baseline and coverage remain independent."""
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
import json

import pytest

from realtime.intraday_quote_bars.snapshot_minute import build_snapshot_minute
from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
from realtime.intraday_quote_bars.rollup import build_rollup, MINUTE_NS
from realtime.split_runtime.config import load_config
from realtime.split_runtime.protocol import bar_document, timestamp
from realtime.tests.runtime.test_l1_snapshot_projection import source_fact
from tests.test_l1_snapshot_minute import fact, START, END

CONTRACT='qmt-l1-native-lots-cny.v1'


def minute(*,baseline=True,coverage=True,start=START,cross_session=False):
    origin=replace(fact(1,-1,'10','100','1000'),event_time_ns=start-1)
    # Deliberately use non-integral amounts: the source decimal must survive,
    # not an implicit Hikyuu storage multiplier or a volume-to-shares factor.
    row=replace(fact(2,1,'11','104','1044.125'),event_time_ns=start+1)
    result=build_snapshot_minute(symbol=row.symbol,trading_date='2026-10-30',
        start_ns=start,end_ns=start+MINUTE_NS,facts=(row,),baseline=origin if baseline else None,
        coverage_complete=coverage,unit_contract=CONTRACT,
        cross_session_baseline_verified=cross_session,include_closing_instant=False)
    return result


def test_native_bar_advertises_lots_and_cny_without_scaling():
    bar=minute().bar
    payload=bar_document(bar,'1m')
    assert payload['unit_contract']==CONTRACT
    assert payload['volume_unit']=='lot' and payload['amount_unit']=='CNY'
    assert payload['volume']==4 and payload['amount']==44.125
    assert payload['exact_decimal']['volume']=='4'
    assert payload['exact_decimal']['amount']=='44.125'
    assert payload['quality']=='COMPLETE'


def test_unknown_unit_payload_keeps_null_unit_metadata():
    payload=bar_document(replace(minute().bar,unit_contract='UNVERIFIED',
        quality='PARTIAL',volume=None,amount=None),'1m')
    assert payload['unit_contract']=='UNVERIFIED'
    assert payload['volume_unit'] is payload['amount_unit'] is None
    assert payload['volume'] is payload['amount'] is None


@pytest.mark.parametrize('baseline,coverage,reason',[(False,True,'MISSING_BASELINE'),(True,False,'INPUT_GAP')])
def test_approved_units_do_not_bypass_missing_baseline_or_input_gap(baseline,coverage,reason):
    result=minute(baseline=baseline,coverage=coverage)
    assert reason in result.reasons and result.bar.quality=='PARTIAL'
    assert result.bar.volume is result.bar.amount is None


def test_native_rollup_preserves_sum_in_the_same_units():
    first=minute().bar
    start=timestamp(first.trading_date,13)
    children=tuple(replace(first,label_ns=start+(i+1)*MINUTE_NS,committed=True) for i in range(4))
    current=replace(first,label_ns=start+5*MINUTE_NS)
    bar=build_rollup(start_ns=start,period_minutes=5,history=children,current=current,include_opening_auction=False)
    payload=bar_document(bar,'5m')
    assert payload['unit_contract']==CONTRACT
    assert payload['volume']==20 and payload['amount']==220.625


def test_unit_confirmation_does_not_confirm_cross_session_baseline_or_auction():
    start=timestamp('2026-10-30',13)
    baseline=replace(fact(1,-1,'10','100','1000'),event_time_ns=timestamp('2026-10-30',11,29,59))
    row=replace(fact(2,1,'10','104','1044'),event_time_ns=start+1)
    result=build_snapshot_minute(symbol=row.symbol,trading_date='2026-10-30',start_ns=start,
        end_ns=start+MINUTE_NS,facts=(row,),baseline=baseline,coverage_complete=True,
        unit_contract=CONTRACT,include_closing_instant=False)
    assert 'CROSS_SESSION_BASELINE_UNVERIFIED' in result.reasons
    assert result.bar.volume is result.bar.amount is None
    result=build_snapshot_minute(symbol=row.symbol,trading_date='2026-10-30',
        start_ns=timestamp('2026-10-30',9,15),end_ns=timestamp('2026-10-30',9,30),
        facts=(replace(row,event_time_ns=timestamp('2026-10-30',9,25)),),baseline=None,
        coverage_complete=True,unit_contract=CONTRACT,auction_price_confirmed=False,include_closing_instant=False)
    assert result.bar is None and result.reasons==('AUCTION_UNVERIFIED',)


def test_raw_projection_remains_unchanged_and_does_not_use_pvolume():
    raw=source_fact();before=raw.raw_payload
    projected=project_l1_snapshot(raw)
    assert projected.fact.cumulative_volume==Decimal('1161375')
    assert projected.fact.cumulative_amount==Decimal('3410962900.0')
    assert raw.raw_payload==before
    assert projected.unit_contract=='UNVERIFIED'  # Adapter presence is not operator approval.


def test_runtime_config_rejects_arbitrary_labels_that_could_unlock_quantities(tmp_path):
    root=Path(__file__).resolve().parents[3]
    config=json.loads((root/'deploy/realtime/split/split-runtime.example.json').read_text())
    config['root']=str(tmp_path/'realtime-split')
    config['unit_contract']='anything-not-unverified'
    path=tmp_path/'runtime.json';path.write_text(json.dumps(config))
    with pytest.raises(ValueError,match='unit contract'):load_config(path)
