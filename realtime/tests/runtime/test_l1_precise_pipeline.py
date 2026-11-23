from dataclasses import replace
from decimal import Decimal
import json

import pytest

from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot,project_l1_auction_zero,L1ProjectionError
from realtime.intraday_quote_bars.qmt_observed_auction import ObservedOpeningAuction,POLICY
from realtime.intraday_quote_bars.l1_wal_minute_build import build_wal_minute
from realtime.split_runtime.infra import ProcessOwner,SessionState
from realtime.split_runtime.l1 import L1Lane,pack_fact
from realtime.split_runtime.protocol import timestamp
from realtime.tests.runtime.test_l1_minute_wal import LossSink,open_wal
from realtime.tests.runtime.test_l1_auction_baseline import IdleIO
from realtime.tests.runtime.test_qmt_l1_precise_units import CONTRACT,FIXTURE,raw_row
from realtime.tests.runtime.l1_source_fixtures import source_tick


def test_isolated_switch_changes_only_private_l1_config():
    from realtime.split_runtime.l1_service import effective_l1_config
    original=dict(unit_contract='qmt-l1-native-lots-cny.v1',l2_units_verified=False)
    active=effective_l1_config(original,{'DATA_PLATFORM_L1_AUCTION_POLICY':POLICY,'DATA_PLATFORM_L1_VOLUME_POLICY':'pvolume-lots-v2'})
    assert active['unit_contract']==CONTRACT and active['auction_policy']==POLICY
    assert original['unit_contract']=='qmt-l1-native-lots-cny.v1'
    with pytest.raises(ValueError):effective_l1_config(original,{'DATA_PLATFORM_L1_VOLUME_POLICY':'guess'})


def test_actual_wal_projection_cache_is_separated_by_volume_contract(tmp_path):
    c=next(c for c in json.loads(FIXTURE.read_text())['cases'] if c['symbol']=='920098.BJ')
    raw=raw_row(c['symbol'],c['facts'][0]);owner=ProcessOwner(tmp_path/'realtime-split','l1')
    wal=open_wal(owner.root/'l1-minute-wal-test',raw,LossSink())
    try:
        from realtime.runtime.fact_codec import encode_live_fact
        from realtime.intraday_quote_bars.two_minute_buffer import L1Fact
        from struct import pack
        header,body=encode_live_fact(raw);minute=c['label_ns']//60_000_000_000-1
        wal.advance(minute);wal.append(L1Fact(raw.symbol,raw.source_generation,raw.feed_sequence,c['facts'][0]['event_time_ns'],pack('>4sI',b'L1W1',len(header))+header+body))
        legacy=wal.snapshot_projected(raw.symbol,minute)[2][0]
        precise=wal.snapshot_projected(raw.symbol,minute,unit_contract=CONTRACT)[2][0]
        assert legacy.cumulative_volume==Decimal(c['facts'][0]['cumulative_volume'])
        assert precise.cumulative_volume==Decimal(c['facts'][0]['pvolume'])/100
        assert wal.snapshot_projected(raw.symbol,minute)[2][0]==legacy
    finally:wal.close();owner.close()


def test_live_lane_uses_precise_wal_baseline_and_publishes_point_35(tmp_path):
    c=next(c for c in json.loads(FIXTURE.read_text())['cases'] if c['symbol']=='920098.BJ')
    raw=raw_row(c['symbol'],c['facts'][0]);day='2026-11-23'
    owner=ProcessOwner(tmp_path/'realtime-split','l1');state=SessionState(owner,day)
    wal=open_wal(owner.root/'l1-minute-wal-test',raw,LossSink());sent=[]
    try:
        lane=L1Lane(day=day,symbols=(raw.symbol,),wal=wal,state=state,history=lambda **kw:(),io=IdleIO(),
            emit=lambda stream,payload:sent.append(payload) or True,incident=lambda *a:None,
            now_ns=timestamp(day,9,14),unit_contract=CONTRACT,auction_policy=POLICY,publish_raw=False)
        base=project_l1_snapshot(raw_row(c['symbol'],c['baseline']),unit_contract=CONTRACT).fact
        state.put('baseline:'+raw.symbol,pack_fact(base))
        lane.next[raw.symbol]=lane.ends.index(c['label_ns'])
        for row in c['facts']:
            event=raw_row(c['symbol'],row);lane.ingest(event,row['event_time_ns'])
        source_tick(lane,c['label_ns']+3_000_000_000)
        bar=next(p for p in sent if p['period']=='1m' and p['bar_label_ns']==c['label_ns'])
        assert bar['quality']=='COMPLETE' and bar['volume']==.35 and bar['amount']==500
        assert bar['volume_basis']=='pvolume/100' and bar['unit_contract']==CONTRACT
    finally:wal.close();state.close();owner.close()


def test_old_rounded_state_cannot_be_reinterpreted_as_precise(tmp_path):
    c=json.loads(FIXTURE.read_text())['cases'][0];raw=raw_row(c['symbol'],c['baseline'])
    owner=ProcessOwner(tmp_path/'realtime-split','l1');state=SessionState(owner,'2026-11-23')
    wal=open_wal(owner.root/'l1-minute-wal-test',raw,LossSink())
    try:
        state.put('baseline:'+raw.symbol,pack_fact(project_l1_snapshot(raw).fact))
        with pytest.raises(ValueError,match='unit contract'):
            L1Lane(day='2026-11-23',symbols=(raw.symbol,),wal=wal,state=state,history=lambda **kw:(),io=IdleIO(),
                emit=lambda *a:True,incident=lambda *a:None,now_ns=timestamp('2026-11-23',9,14),unit_contract=CONTRACT)
    finally:wal.close();state.close();owner.close()


def test_precise_auction_uses_zero_anchor_and_fractional_trade():
    from realtime.intraday_quote_bars.snapshot_minute import MinuteFact
    start=timestamp('2026-11-23',9,15);end=timestamp('2026-11-23',9,30)
    builder=ObservedOpeningAuction(symbol='920098.BJ',generation=1,trading_date='2026-11-23',start_ns=start,end_ns=end,
        unit_contract=CONTRACT,baseline_volume=None,baseline_amount=None,coverage_complete=False)
    builder.accept(MinuteFact('920098.BJ','zero',start,3,1,Decimal('14.3'),Decimal(0),Decimal(0)))
    builder.accept(MinuteFact('920098.BJ','trade',end-1,4,1,Decimal('14.3'),Decimal('.35'),Decimal(500)))
    restored=ObservedOpeningAuction.from_checkpoint(builder.checkpoint())
    bar=restored.finish(auction_price_confirmed=True)
    assert bar.quality=='COMPLETE' and bar.volume==Decimal('.35') and bar.amount==500


def test_precise_auction_observes_small_execution_even_if_amount_updates_later():
    from realtime.intraday_quote_bars.snapshot_minute import MinuteFact
    start=timestamp('2026-11-23',9,15);end=timestamp('2026-11-23',9,30)
    builder=ObservedOpeningAuction(symbol='920098.BJ',generation=1,trading_date='2026-11-23',start_ns=start,end_ns=end,
        unit_contract=CONTRACT,baseline_volume=None,baseline_amount=None,coverage_complete=False)
    for seq,price,volume,amount in ((3,'10','0','0'),(4,'11','.01','0'),(5,'12','.10','100')):
        builder.accept(MinuteFact('920098.BJ',str(seq),start+seq,seq,1,Decimal(price),Decimal(volume),Decimal(amount)))
    restored=ObservedOpeningAuction.from_checkpoint(builder.checkpoint())
    bar=restored.finish(auction_price_confirmed=True)
    assert bar.quality=='COMPLETE' and (bar.open,bar.high,bar.low,bar.close)==tuple(map(Decimal,('11','12','11','12')))
    assert bar.volume==Decimal('.10') and bar.amount==100


@pytest.mark.parametrize('period',[5,15,30,60])
def test_higher_periods_sum_fractional_lots_and_reject_legacy_children(period):
    from realtime.intraday_quote_bars.rollup import build_rollup,RollupError
    from realtime.intraday_quote_bars.snapshot_minute import build_snapshot_minute,MinuteFact
    start=timestamp('2026-11-23',13)
    base=MinuteFact('920098.BJ','base',start-1,1,1,Decimal(10),Decimal(100),Decimal(1000))
    result=build_snapshot_minute(symbol=base.symbol,trading_date='2026-11-23',start_ns=start,end_ns=start+60_000_000_000,
        facts=(replace(base,event_id='trade',event_time_ns=start+1,sequence=2,cumulative_volume=Decimal('100.35'),cumulative_amount=Decimal(1500)),),
        baseline=base,coverage_complete=True,unit_contract=CONTRACT,include_closing_instant=False,cross_session_baseline_verified=True)
    children=tuple(replace(result.bar,label_ns=start+(i+1)*60_000_000_000,committed=True) for i in range(period-1))
    current=replace(result.bar,label_ns=start+period*60_000_000_000)
    bar=build_rollup(start_ns=start,period_minutes=period,history=children,current=current,include_opening_auction=False)
    assert bar.volume==Decimal('.35')*period and bar.amount==Decimal(500)*period
    with pytest.raises(RollupError):build_rollup(start_ns=start,period_minutes=period,
        history=(replace(children[0],unit_contract='qmt-l1-native-lots-cny.v1'),)+children[1:],current=current,include_opening_auction=False)
