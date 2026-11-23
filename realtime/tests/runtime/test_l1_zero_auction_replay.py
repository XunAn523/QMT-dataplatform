"""Recorded 688798 boundary shape; subsequent minutes are synthetic controls."""
from dataclasses import replace
from decimal import Decimal

import pytest

from realtime.intraday_quote_bars.l1_committed_history import CommittedHistory
from realtime.intraday_quote_bars.l1_minute_wal import L1MinuteWal
from realtime.intraday_quote_bars.qmt_observed_auction import POLICY
from realtime.intraday_quote_bars.rollup import CARRY_FORWARD_POLICY
from realtime.split_runtime.infra import ProcessOwner, SessionState
from realtime.split_runtime.l1 import L1Lane
from realtime.split_runtime.protocol import NS, timestamp
from realtime.tests.runtime.test_l1_minute_wal import LossSink, open_wal, Fence
from realtime.tests.runtime.test_l1_recorded_idle_rollups import ConfirmedMinutes
from realtime.tests.runtime.test_l1_wal_minute_build import event


def test_688798_zero_auction_and_0937_are_complete_and_unblock_rollups(tmp_path):
    day, symbol = '2026-11-20', '688798.SH'
    base = timestamp(day, 9, 30)
    initial = replace(event(base, offset_ms=-883000, seq=2, price=0, volume=0, amount=0), symbol=symbol)
    owner = ProcessOwner(tmp_path/'realtime-split', 'l1')
    state = SessionState(owner, day)
    loss = LossSink()
    driver='000333.SZ'
    wal = L1MinuteWal(root=owner.root/day/'l1-minute-wal-zero-v3',
        session_id=initial.source_session_id,generation=initial.source_generation,
        symbols=(symbol,driver),fence=Fence(),loss_sink=loss,max_items=100,
        max_payload_bytes=100_000,max_disk_bytes=16*1024*1024,min_free_bytes=0)
    storage = ConfirmedMinutes()
    sent, incidents = [], []
    lane = L1Lane(day=day, symbols=(symbol,driver), wal=wal, state=state,
        history=CommittedHistory(storage, session_id=initial.source_session_id), io=storage,
        emit=lambda stream, payload: (sent.append(payload) if stream=='bars' else None) or True,
        incident=lambda *args: incidents.append(args), now_ns=base-900*NS,
        unit_contract='qmt-l1-native-lots-cny.v1', auction_policy=POLICY,
        empty_minute_policy=CARRY_FORWARD_POLICY)
    def receive(offset, seq, price):
        source = base+offset*NS
        raw = replace(event(base, offset_ms=offset*1000, seq=seq, price=price, volume=0, amount=0),
                      symbol=symbol, received_at_utc_ns=source+10*NS)
        # Deliberately different receipt time; only source progress seals Bars.
        lane.ingest(raw, source+10*NS)
        lane.tick(source+10*NS)
    try:
        for offset, seq, price in ((-883,2,0),(-553,3,60.85),(-523,4,0),(-343,5,60.85),(-313,6,0)):
            receive(offset, seq, price)
            assert wal.load_auction_checkpoint(symbol) is not None
        assert state.get('l1-last-gap:'+symbol) is None
        # Synthetic other-symbol callbacks advance the shared source clock
        # while 688798 has no snapshot. Wall time never advances it.
        for index in range(8):
            source=base+(index*60-60+17)*NS
            raw=replace(event(source,offset_ms=0,seq=index+1,price=10,volume=0,amount=0),
                        symbol=driver,received_at_utc_ns=source+10*NS)
            lane.ingest(raw,source+10*NS);lane.tick(source+10*NS)
        # First regular positive snapshot matches the recorded 09:36:17.
        receive(377,7,60.85)
        for minute in range(7, 61):
            receive(minute*60+17, minute+1, 60.85)
        sent=[bar for bar in sent if bar['symbol']==symbol]
        auction = next(bar for bar in sent if bar['period']=='1m' and bar['label_ns']==base)
        minute = next(bar for bar in sent if bar['period']=='1m' and bar['label_ns']==base+7*60*NS)
        for bar in (auction, minute):
            assert bar['quality']=='COMPLETE'
            assert tuple(Decimal(str(bar[key])) for key in ('open','high','low','close'))==(Decimal('60.85'),)*4
            assert Decimal(str(bar['volume']))==Decimal(str(bar['amount']))==0
        for period in (5,15,30,60):
            matches=[bar for bar in sent if bar['period']==f'{period}m' and bar['label_ns']==base+period*60*NS]
            assert len(matches)==1 and matches[0]['quality']=='COMPLETE', (period, incidents)
        assert len({(bar['period'],bar['label_ns']) for bar in sent})==len(sent)
        assert not any(code in {'INVALID_L1_ZERO_COUNTER_PROOF','L1_SEQUENCE_GAP','MINUTE_PARTIAL','BAR_EMISSION'}
                       for code, _, _ in incidents), incidents
        assert not loss.rows
    finally:
        wal.close();state.close();owner.close()


def test_zero_auction_wal_progress_cannot_be_rolled_back(tmp_path):
    from realtime.intraday_quote_bars.opening_auction import OpeningAuction
    from realtime.intraday_quote_bars.l1_minute_wal import MinuteWalError
    from tests.test_qmt_observed_auction import auction
    from tests.test_qmt_zero_volume_auction import zero
    raw=replace(event(timestamp('2026-10-29',9,15),offset_ms=0,seq=2,price=0,volume=0,amount=0),symbol='600900.SH')
    wal=open_wal(tmp_path/'l1-minute-wal-zero',raw,LossSink())
    try:
        builder=auction();builder.observe_zero(zero(2,9,15))
        wal.save_auction_checkpoint(builder)
        old=builder.checkpoint()
        builder.observe_zero(zero(3,9,20));wal.save_auction_checkpoint(builder)
        with pytest.raises(MinuteWalError,match='regression'):
            wal.save_auction_checkpoint(OpeningAuction.from_checkpoint(old))
    finally:wal.close()


def test_preauction_current_day_price_seeds_zero_price_auction_without_wall_clock(tmp_path):
    day='2026-11-20';base=timestamp(day,9,30)
    raw=event(base,offset_ms=-960000,seq=1,price=10,volume=0,amount=0)
    owner=ProcessOwner(tmp_path/'realtime-split','l1');state=SessionState(owner,day)
    wal=open_wal(owner.root/day/'l1-minute-wal-reference',raw,LossSink())
    storage=ConfirmedMinutes();sent=[]
    lane=L1Lane(day=day,symbols=(raw.symbol,),wal=wal,state=state,
        history=CommittedHistory(storage,session_id=raw.source_session_id),io=storage,
        emit=lambda stream,value:(sent.append(value) if stream=='bars' else None) or True,
        incident=lambda *args:None,now_ns=timestamp(day,8,50),
        unit_contract='qmt-l1-native-lots-cny.v1',auction_policy=POLICY,
        empty_minute_policy=CARRY_FORWARD_POLICY)
    try:
        for offset,seq,price in ((-960,1,10),(-899,2,0),(-300,3,0),(3,4,0)):
            source=base+offset*NS
            packet=replace(event(base,offset_ms=offset*1000,seq=seq,price=price,volume=0,amount=0),
                           received_at_utc_ns=timestamp(day,15,30))
            lane.ingest(packet,timestamp(day,15,30));lane.tick(timestamp(day,15,30))
        auction=next(bar for bar in sent if bar['label_ns']==base)
        assert tuple(Decimal(str(auction[k])) for k in ('open','high','low','close'))==(Decimal(10),)*4
        assert Decimal(str(auction['volume']))==Decimal(str(auction['amount']))==0
        assert auction['quality']=='COMPLETE'
    finally:wal.close();state.close();owner.close()
