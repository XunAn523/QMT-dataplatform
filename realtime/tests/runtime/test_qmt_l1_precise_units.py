from dataclasses import replace
from decimal import Decimal
import json
from pathlib import Path

import pytest

from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot,L1ProjectionError
from realtime.intraday_quote_bars.qmt_l1_units import bar_unit_metadata,validate_l1_unit_contract
from realtime.intraday_quote_bars.snapshot_minute import build_snapshot_minute
from realtime.tests.runtime.test_l1_snapshot_projection import source_fact

CONTRACT='qmt-l1-pvolume-lots-cny.v2'
FIXTURE=Path(__file__).parents[1]/'fixtures/qmt_l1_pvolume_20261123.json'


def raw_row(symbol,row):
    raw=source_fact()
    document=json.loads(raw.raw_payload)
    document['event_time_ns']=row['event_time_ns']
    document['vendor_payload']=dict(time=row['event_time_ns']//1_000_000,
        lastPrice=float(row['price']),volume=int(row['cumulative_volume']),
        pvolume=int(row['pvolume']),amount=float(row['cumulative_amount']))
    return replace(raw,symbol=symbol,feed_sequence=row['sequence'],raw_payload=json.dumps(document).encode())


def test_precise_volume_contract_has_explicit_units_and_source_basis():
    assert validate_l1_unit_contract(CONTRACT)==CONTRACT
    metadata=bar_unit_metadata(CONTRACT)
    assert metadata['volume_unit']=='lot' and metadata['amount_unit']=='CNY'
    assert metadata['volume_basis']=='pvolume/100'


@pytest.mark.parametrize('symbol',['600900.SH','000333.SZ','920098.BJ'])
def test_35_shares_are_point_35_lots_and_raw_payload_is_not_modified(symbol):
    raw=replace(source_fact(),symbol=symbol)
    doc=json.loads(raw.raw_payload);doc['vendor_payload'].update(volume=1287,pvolume=128739)
    raw=replace(raw,raw_payload=json.dumps(doc).encode());before=raw.raw_payload
    result=project_l1_snapshot(raw,unit_contract=CONTRACT)
    assert result.fact.cumulative_volume==Decimal('1287.39')
    assert result.unit_contract==CONTRACT and raw.raw_payload==before
    assert project_l1_snapshot(raw).fact.cumulative_volume==Decimal('1287')


@pytest.mark.parametrize('bad',[None,True,-1,1.5,'128739'])
def test_precise_mode_never_falls_back_to_rounded_volume(bad):
    raw=source_fact();doc=json.loads(raw.raw_payload)
    if bad is None:doc['vendor_payload'].pop('pvolume')
    else:doc['vendor_payload']['pvolume']=bad
    raw=replace(raw,raw_payload=json.dumps(doc).encode())
    with pytest.raises(L1ProjectionError):project_l1_snapshot(raw,unit_contract=CONTRACT)


@pytest.mark.parametrize('index',range(4))
def test_recorded_partial_minute_becomes_precise_complete_without_fabricated_zero(index):
    c=json.loads(FIXTURE.read_text(encoding='utf8'))['cases'][index]
    baseline=project_l1_snapshot(raw_row(c['symbol'],c['baseline']),unit_contract=CONTRACT).fact
    facts=tuple(project_l1_snapshot(raw_row(c['symbol'],row),unit_contract=CONTRACT).fact for row in c['facts'])
    result=build_snapshot_minute(symbol=c['symbol'],trading_date='2026-11-23',start_ns=c['label_ns']-60_000_000_000,
        end_ns=c['label_ns'],facts=facts,baseline=baseline,coverage_complete=True,unit_contract=CONTRACT,include_closing_instant=False)
    assert result.reasons==() and result.bar.quality=='COMPLETE'
    assert result.bar.volume==Decimal(c['expected_volume'])
    assert result.bar.amount==Decimal(c['expected_amount'])


def test_intermediate_one_sided_counter_change_does_not_void_coherent_minute_total():
    from tests.test_l1_snapshot_minute import fact,START,END
    baseline=fact(1,-1,'10','100','1000')
    result=build_snapshot_minute(symbol=baseline.symbol,trading_date='2026-10-30',start_ns=START,end_ns=END,
        facts=(fact(2,1,'10','100.01','1000'),fact(3,2,'11','100.10','1100')),
        baseline=baseline,coverage_complete=True,unit_contract=CONTRACT,include_closing_instant=False)
    assert result.reasons==() and result.bar.volume==Decimal('.10') and result.bar.amount==100


@pytest.mark.parametrize('volume,amount,reason',[('99','1100','CUMULATIVE_ROLLBACK'),('100.1','1000','CUMULATIVE_INCONSISTENT')])
def test_real_rollback_or_one_sided_final_delta_remains_partial(volume,amount,reason):
    from tests.test_l1_snapshot_minute import fact,START,END
    baseline=fact(1,-1,'10','100','1000')
    result=build_snapshot_minute(symbol=baseline.symbol,trading_date='2026-10-30',start_ns=START,end_ns=END,
        facts=(fact(2,1,'11',volume,amount),),baseline=baseline,coverage_complete=True,unit_contract=CONTRACT,include_closing_instant=False)
    assert reason in result.reasons and result.bar.quality=='PARTIAL'
    assert result.bar.volume is result.bar.amount is None
