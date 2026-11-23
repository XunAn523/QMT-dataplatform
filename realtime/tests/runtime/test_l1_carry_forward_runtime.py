from realtime.tests.runtime.l1_source_fixtures import source_tick
from dataclasses import replace
from decimal import Decimal

import pytest

from realtime.intraday_quote_bars.rollup import CARRY_FORWARD_POLICY,CARRY_FORWARD_SCOPE
from realtime.split_runtime.l1_history import CachedCommittedHistory
from realtime.split_runtime.protocol import NS,timestamp
from realtime.tests.runtime.test_l1_no_update_recovery import idle_lane,ConfirmingStorage,receive,following_event
from realtime.tests.runtime.test_l1_midday_baseline import midday_lane


def enable(lane):
    lane.empty_minute_policy=CARRY_FORWARD_POLICY
    storage=ConfirmingStorage();lane.io=storage
    return storage


def test_empty_minute_is_generated_before_a_following_snapshot_exists(idle_lane):
    lane,previous,end,sent,incidents=idle_lane;storage=enable(lane)
    source_tick(lane,end+3*NS);source_tick(lane,end+4*NS)
    rows=[x for x in sent if x['period']=='1m' and x['label_ns']==end]
    assert len(rows)==1
    assert rows[0]['open']==rows[0]['high']==rows[0]['low']==rows[0]['close']==64.15
    assert rows[0]['volume']==rows[0]['amount']==0
    assert rows[0]['quality_scope']==CARRY_FORWARD_SCOPE and rows[0]['contains_carry_forward']
    assert rows[0]['quality']=='COMPLETE' and not incidents
    assert any(r['label_ns']==end for r in storage.rows.values())
    assert lane.state.get('baseline:'+previous.symbol)['sequence']==previous.feed_sequence


def test_consecutive_empty_minutes_do_not_fabricate_new_source_facts(idle_lane):
    lane,previous,end,sent,incidents=idle_lane;enable(lane)
    for i in range(3):source_tick(lane,end+i*60*NS+3*NS)
    rows=[x for x in sent if x['period']=='1m']
    assert len(rows)==3 and all(x['open']==x['close']==64.15 and x['volume']==0 for x in rows)
    assert lane.state.get('baseline:'+previous.symbol)['event_time_ns']==end-66*NS


def test_no_valid_last_price_still_cannot_create_prices(idle_lane):
    lane,previous,end,sent,incidents=idle_lane;enable(lane)
    lane.state.put('baseline:'+previous.symbol,None)
    source_tick(lane,end+3*NS)
    assert not any(x['period']=='1m' for x in sent)


def test_late_actual_snapshot_corrects_storage_without_a_second_ws_push(idle_lane):
    lane,previous,end,sent,incidents=idle_lane;storage=enable(lane)
    source_tick(lane,end+3*NS);source_tick(lane,end+4*NS)
    raw=following_event(previous,end,offset_ms=-2000,price=64.16,volume=1307,amount=8446332)
    receive(lane,raw,end+5*NS);source_tick(lane,end+6*NS)
    latest=max((r for r in storage.rows.values() if r['label_ns']==end),key=lambda r:r['revision'])
    assert latest['revision']>1 and latest['quality_scope']=='OBSERVED_L1_SNAPSHOTS_ONLY'
    assert Decimal(latest['close'])==Decimal('64.16') and Decimal(latest['volume'])==2
    assert len([x for x in sent if x['period']=='1m' and x['label_ns']==end])==1


def test_fill_convention_does_not_erase_a_recorded_source_gap(idle_lane):
    lane,previous,end,sent,incidents=idle_lane;enable(lane)
    lane.gap(previous.symbol,'SOURCE_TRANSPORT_GAP',end-5*NS)
    source_tick(lane,end+3*NS)
    row=next(x for x in sent if x['period']=='1m' and x['label_ns']==end)
    assert row['contains_carry_forward'] and row['volume']==row['amount']==0
    assert lane.state.get('l1-last-gap:'+previous.symbol)['reason']=='SOURCE_TRANSPORT_GAP'
    assert any(code=='SOURCE_TRANSPORT_GAP' for code,_,_ in incidents)


def test_existing_snapshot_with_rolled_back_counter_is_not_replaced_by_fill(idle_lane):
    lane,previous,end,sent,incidents=idle_lane;enable(lane)
    raw=following_event(previous,end,offset_ms=-2000,volume=1304)
    receive(lane,raw,end-2*NS);source_tick(lane,end+3*NS)
    row=next(x for x in sent if x['period']=='1m' and x['label_ns']==end)
    assert row['quality']=='PARTIAL' and row['volume'] is None
    assert row['contains_carry_forward'] is False


@pytest.mark.parametrize('cached',[False,True])
def test_empty_afternoon_hour_generates_all_1m_and_5_15_30_60m(midday_lane,cached,request):
    lane,receive_am,sent,incidents,am_end,storage,loss=midday_lane
    lane.empty_minute_policy=CARRY_FORWARD_POLICY
    if cached:
        lane.history=CachedCommittedHistory(storage,session_id=lane.wal.source_identity[0])
        request.addfinalizer(lane.history.close)
    receive_am(2534,am_end-17*NS)
    source_tick(lane,am_end+3*NS);source_tick(lane,am_end+4*NS)
    start=timestamp(lane.day,13)
    before_pm=len(incidents)
    for i in range(1,61):
        source_tick(lane,start+i*60*NS+3*NS)
        source_tick(lane,start+i*60*NS+4*NS)
    minutes=[x for x in sent if x['period']=='1m' and start<x['label_ns']<=start+3600*NS]
    assert len(minutes)==60
    assert all(x['close']==29.73 and x['volume']==x['amount']==0 for x in minutes)
    for period in (5,15,30,60):
        rows=[x for x in sent if x['period']==f'{period}m' and x['label_ns']==start+period*60*NS]
        assert len(rows)==1 and rows[0]['quality_scope']==CARRY_FORWARD_SCOPE
        assert rows[0]['contains_carry_forward'] and rows[0]['volume']==rows[0]['amount']==0
    assert not [item for item in incidents[before_pm:] if item[0] in {
        'L1_AFTERNOON_BASELINE_UNVERIFIED','NO_VERIFIED_MINUTE','MINUTE_PARTIAL','BAR_EMISSION'}]


@pytest.mark.parametrize('missing_labels',[(3,46,50),(5,),(),(1,120)])
@pytest.mark.parametrize('cached',[False,True])
def test_recorded_missing_label_shapes_no_longer_suppress_afternoon_rollups(midday_lane,missing_labels,cached,request):
    """Use the Nov13 missing labels with synthetic snapshots, not a market replay."""
    lane,receive_am,sent,incidents,am_end,storage,loss=midday_lane
    lane.empty_minute_policy=CARRY_FORWARD_POLICY
    if cached:
        lane.history=CachedCommittedHistory(storage,session_id=lane.wal.source_identity[0])
        request.addfinalizer(lane.history.close)
    receive_am(2534,am_end-17*NS)
    source_tick(lane,am_end+3*NS);source_tick(lane,am_end+4*NS)
    start=timestamp(lane.day,13);seq=2534;volume=307252;amount=914737900
    for label in range(1,121):
        if label not in missing_labels:
            seq+=1;volume+=10;amount+=29730
            receive_am(seq,start+(label-1)*60*NS+NS,volume=volume,amount=amount)
        source_tick(lane,start+label*60*NS+3*NS);source_tick(lane,start+label*60*NS+4*NS)
    minutes=[x for x in sent if x['period']=='1m' and start<x['label_ns']<=start+7200*NS]
    assert len(minutes)==120
    assert sum(x['contains_carry_forward'] for x in minutes)==len(missing_labels)
    assert all(x['quality']=='COMPLETE' for x in minutes)
    for period in (5,15,30,60):
        windows=[x for x in sent if x['period']==f'{period}m' and start<x['label_ns']<=start+7200*NS]
        assert len(windows)==120//period
        for window in windows:
            children=[x for x in minutes if window['label_ns']-period*60*NS<x['label_ns']<=window['label_ns']]
            assert window['volume']==sum(x['volume'] for x in children)
            assert window['contains_carry_forward']==any(x['contains_carry_forward'] for x in children)


def test_first_real_pm_snapshot_after_filled_noon_and_pm_minute_keeps_daily_anchor(midday_lane):
    lane,receive_am,sent,incidents,am_end,storage,loss=midday_lane
    lane.empty_minute_policy=CARRY_FORWARD_POLICY
    source_tick(lane,am_end+3*NS);source_tick(lane,am_end+4*NS)
    start=timestamp(lane.day,13)
    source_tick(lane,start+63*NS);source_tick(lane,start+64*NS)
    receive_am(2534,start+65*NS,volume=306010,amount=910029730)
    source_tick(lane,start+123*NS)
    actual=next(x for x in sent if x['period']=='1m' and x['label_ns']==start+120*NS)
    assert actual['quality']=='COMPLETE' and actual['volume']==10 and actual['amount']==29730
    assert not actual['contains_carry_forward']


@pytest.mark.parametrize('sequence,volume',[(2535,306010),(2534,305999)])
def test_normal_empty_pm_minute_defers_counter_checks_until_real_snapshot(midday_lane,sequence,volume):
    lane,receive_am,sent,incidents,am_end,storage,loss=midday_lane
    lane.empty_minute_policy=CARRY_FORWARD_POLICY
    source_tick(lane,am_end+3*NS);source_tick(lane,am_end+4*NS)
    start=timestamp(lane.day,13);before_pm=len(incidents)
    source_tick(lane,start+63*NS);source_tick(lane,start+64*NS)
    assert not [item for item in incidents[before_pm:] if item[0]=='L1_AFTERNOON_BASELINE_UNVERIFIED']
    filled=next(x for x in sent if x['period']=='1m' and x['label_ns']==start+60*NS)
    assert filled['quality']=='COMPLETE' and filled['contains_carry_forward']
    receive_am(sequence,start+65*NS,volume=volume,amount=910029730)
    source_tick(lane,start+123*NS)
    actual=next(x for x in sent if x['period']=='1m' and x['label_ns']==start+120*NS)
    assert actual['quality']=='PARTIAL' and not actual['contains_carry_forward']
    assert any(code=='L1_AFTERNOON_BASELINE_UNVERIFIED' and detail['reason']=='NONADJACENT_OR_ROLLED_BACK_COUNTERS'
        for code,_,detail in incidents[before_pm:])
