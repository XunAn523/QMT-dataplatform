from realtime.tests.runtime.l1_source_fixtures import source_tick
from dataclasses import replace
from decimal import Decimal
import time

import pytest

from realtime.intraday_quote_bars.l1_minute_wal import MinuteWalError
from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
from realtime.split_runtime.infra import ProcessOwner, SessionState
from realtime.split_runtime.l1 import L1Lane, pack_fact
from realtime.split_runtime.protocol import NS, timestamp
from realtime.tests.runtime.test_l1_minute_wal import LossSink, open_wal
from realtime.tests.runtime.test_l1_wal_minute_build import event


@pytest.mark.parametrize('cached', [False, True])
@pytest.mark.parametrize('zero_price', [29.70, 0])
@pytest.mark.parametrize('traded', [False, True])
def test_observed_auction_commits_and_unblocks_first_5_15_30_60m_once(tmp_path, cached, zero_price, traded):
    from realtime.intraday_quote_bars.l1_committed_history import CommittedHistory
    from realtime.intraday_quote_bars.l1_minute_commit import make_minute_row
    from realtime.intraday_quote_bars.qmt_observed_auction import POLICY
    from realtime.split_runtime.infra import AsyncLatestIO
    from realtime.split_runtime.l1_history import CachedCommittedHistory
    from realtime.split_runtime.storage import unpack_bar
    day = '2026-11-02'
    base = timestamp(day,9,30)
    zero = event(base,offset_ms=-899000,seq=1,price=zero_price,volume=0,amount=0)
    if zero_price == 0: zero = replace(zero,symbol='920189.BJ')
    owner = ProcessOwner(tmp_path / 'realtime-split','l1')
    state = SessionState(owner,day)
    wal = open_wal(owner.root / day / 'l1-minute-wal-test',zero,LossSink())
    rows,sent,errors = [],[],[]
    class Backend:
        def read_versions(self,key,labels):return tuple(r for r in rows if r['label_ns'] in labels)
    def write(key,value):
        rows.append(make_minute_row(unpack_bar(value['bar']),session_id=value['session'],written_at_utc_ns=value['written_at']))
        return 'CONFIRMED'
    io = AsyncLatestIO(write)
    history = (CachedCommittedHistory if cached else CommittedHistory)(Backend(),session_id=zero.source_session_id)
    lane = L1Lane(day=day,symbols=(zero.symbol,),wal=wal,state=state,history=history,io=io,
        emit=lambda stream,payload:(sent.append(payload) if stream == 'bars' else None) or True,
        incident=lambda *args:errors.append(args),now_ns=base-899*NS,
        unit_contract='qmt-l1-native-lots-cny.v1',auction_policy=POLICY)
    def ingest(raw,now):
        lane.ingest(replace(raw,symbol=zero.symbol,received_at_utc_ns=now),now)
        deadline=time.monotonic()+2
        while state.pending():
            assert time.monotonic()<deadline
            source_tick(lane,now)
            time.sleep(.002)
    try:
        ingest(zero,base-899*NS)
        auction_volume, auction_amount = (8880,26311400) if traded else (0,0)
        ingest(event(base,offset_ms=-300000,seq=2,price=29.63,
            volume=auction_volume,amount=auction_amount),base-300*NS)
        for i in range(61):
            now=base+i*60*NS+NS
            ingest(event(base,offset_ms=i*60000+1000,seq=i+3,price=29.65,
                volume=auction_volume+1+i,amount=auction_amount+1000+i*1000),now)
        auction = next(b for b in sent if b['label_ns']==base)
        assert auction['quality']=='COMPLETE'
        assert Decimal(str(auction['open']))==Decimal('29.63')
        assert Decimal(str(auction['volume']))==auction_volume
        assert Decimal(str(auction['amount']))==auction_amount
        if not traded:
            assert len({auction[key] for key in ('open','high','low','close')})==1
        for period in (5,15,30,60):
            expected=base+period*60*NS
            matches=[b for b in sent if b['period']==f'{period}m' and b['label_ns']==expected]
            assert len(matches)==1
            assert matches[0]['quality']=='COMPLETE'
            assert matches[0]['child_labels']==[base+i*60*NS for i in range(period+1)]
            assert Decimal(str(matches[0]['volume']))==auction_volume+period
        before=len(sent)
        lane._build(zero.symbol,base+5*60*NS,base+61*60*NS,publish=True)
        assert len(sent)==before
        assert not any(code=='BAR_EMISSION' for code,_,_ in errors),errors
        # Proofs survive WAL serialization, and a later real gap cannot be cleared.
        restored=wal.load_auction_checkpoint(zero.symbol)
        if zero_price==0:
            restored._zero_counter_anchor['source_session_id']='another-session'
            with pytest.raises(MinuteWalError,match='source session'):
                wal.save_auction_checkpoint(restored)
            restored=wal.load_auction_checkpoint(zero.symbol)
        restored.mark_gap()
        wal.save_auction_checkpoint(restored)
        assert wal.load_auction_checkpoint(zero.symbol).finish(auction_price_confirmed=True).quality=='PARTIAL'
        restored=wal.load_auction_checkpoint(zero.symbol)
        restored._explicit_gap=False
        with pytest.raises(MinuteWalError,match='regression'):
            wal.save_auction_checkpoint(restored)
    finally:
        io.close()
        if cached:history.close()
        wal.close();state.close();owner.close()


def test_worker_observed_policy_keeps_old_rollback_wal_untouched(tmp_path,monkeypatch):
    from hashlib import sha256
    from realtime.intraday_quote_bars.opening_auction import OpeningAuction
    from realtime.intraday_quote_bars.qmt_observed_auction import POLICY,ObservedOpeningAuction
    from realtime.split_runtime.infra import encode
    from realtime.split_runtime.l1_service import L1BarWorker
    from tests.test_l2_session_admission import calendar
    day='2026-11-02'
    now=timestamp(day,9,15,1)
    monkeypatch.setattr(time,'time_ns',lambda:now)
    raw=event(timestamp(day,9,15),offset_ms=1000,seq=1,price=29.70,volume=0,amount=0)
    owner=ProcessOwner(tmp_path/'realtime-split','l1')
    old_tag=sha256(encode((raw.source_session_id,raw.source_generation))).hexdigest()[:24]
    old_root=owner.root/day/('l1-minute-wal-'+old_tag)
    old=open_wal(old_root,raw,LossSink())
    legacy=OpeningAuction(symbol=raw.symbol,generation=raw.source_generation,trading_date=day,
        start_ns=timestamp(day,9,15),end_ns=timestamp(day,9,30),unit_contract='qmt-l1-native-lots-cny.v1',
        baseline_volume=None,baseline_amount=None,coverage_complete=False)
    old.save_auction_checkpoint(legacy)
    original=legacy.checkpoint()
    old.close()
    class Storage:
        class backend:
            def read_versions(self,*args):return ()
        def write(self,*args):return 'CONFIRMED'
    worker=L1BarWorker(dict(l1_symbols=(raw.symbol,),unit_contract='qmt-l1-native-lots-cny.v1',
        auction_policy=POLICY,auction_confirmed=False,baseline_zero_verified=False,
        cross_session_verified=False,calendar=calendar()),owner,Storage(),lambda *args:None,
        clean_session=lambda **kwargs:False,offer_exception=lambda *args:True)
    try:
        assert worker.offer(replace(raw,received_at_utc_ns=now),now)
        deadline=time.monotonic()+3
        while not worker.view().get('ready'):
            assert time.monotonic()<deadline,worker.view()
            time.sleep(.01)
        assert worker.view()['auction_policy']==POLICY
    finally:
        worker.close()
    try:
        old=open_wal(old_root,raw,LossSink())
        assert old.load_auction_checkpoint(raw.symbol).checkpoint()==original
        old.close()
        new_roots=[p for p in (owner.root/day).glob('l1-minute-wal-*') if p!=old_root]
        assert len(new_roots)==1
        new=open_wal(new_roots[0],raw,LossSink())
        assert isinstance(new.load_auction_checkpoint(raw.symbol),ObservedOpeningAuction)
        new.close()
    finally:owner.close()


class IdleIO:
    def results(self): return ()
    def offer(self, *args): return True


@pytest.mark.parametrize('auction_confirmed', [False, True])
def test_raw_auction_counters_anchor_first_continuous_minute_even_without_auction_bar(tmp_path, auction_confirmed):
    day = '2026-11-02'
    auction_end = timestamp(day, 9, 30)
    auction = event(auction_end, offset_ms=-300000, seq=1, price=29.63,
                    volume=8880, amount=26311400)
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    state = SessionState(owner, day)
    wal = open_wal(owner.root / day / 'l1-minute-wal-test', auction, LossSink())
    sent, incidents = [], []
    lane = L1Lane(day=day, symbols=(auction.symbol,), wal=wal, state=state,
        history=lambda **kwargs: (), io=IdleIO(),
        emit=lambda stream, payload: (sent.append(payload) if stream == 'bars' else None) or True,
        incident=lambda *args: incidents.append(args), now_ns=timestamp(day, 9, 14, 30),
        unit_contract='qmt-l1-native-lots-cny.v1', auction_confirmed=auction_confirmed)
    try:
        auction_time = auction_end - 300 * NS
        lane.ingest(replace(auction, received_at_utc_ns=auction_time), auction_time)
        first = event(auction_end, offset_ms=1000, seq=2, price=29.65,
                      volume=9000, amount=26667200)
        lane.ingest(replace(first, received_at_utc_ns=auction_end + NS), auction_end + NS)
        assert state.get('baseline:' + auction.symbol) == pack_fact(project_l1_snapshot(auction).fact)
        source_tick(lane,auction_end + 63 * NS)
        minute = next(bar for bar in sent if bar['label_ns'] == auction_end + 60 * NS)
        assert minute['quality'] == 'COMPLETE'
        assert Decimal(str(minute['volume'])) == 120
        assert Decimal(str(minute['amount'])) == 355800
        baseline = state.get('baseline:' + auction.symbol)
        count = len(sent)
        lane._build(auction.symbol, auction_end, auction_end + 64 * NS, publish=False)
        assert state.get('baseline:' + auction.symbol) == baseline
        assert len(sent) == count
        if not auction_confirmed:
            assert all(bar['label_ns'] != auction_end for bar in sent)
            assert any(code == 'NO_VERIFIED_MINUTE' for code, _, _ in incidents)
        else:
            # Preserving a raw baseline does not make an unverified auction complete.
            assert next(bar for bar in sent if bar['label_ns'] == auction_end)['quality'] == 'PARTIAL'
    finally:
        wal.close()
        state.close()
        owner.close()
