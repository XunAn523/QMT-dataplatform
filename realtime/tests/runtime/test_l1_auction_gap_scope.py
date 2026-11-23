from dataclasses import replace

import pytest

from realtime.intraday_quote_bars.qmt_observed_auction import POLICY
from realtime.split_runtime.infra import ProcessOwner,SessionState
from realtime.split_runtime.l1 import L1Lane
from realtime.split_runtime.protocol import timestamp,NS
from realtime.tests.runtime.test_l1_auction_baseline import IdleIO
from realtime.tests.runtime.test_l1_minute_wal import LossSink,open_wal
from realtime.tests.runtime.test_l1_wal_minute_build import event


@pytest.mark.parametrize('hour,minute,expected',[(8,45,'COMPLETE'),(9,14,'COMPLETE'),(9,15,'COMPLETE')])
def test_preauction_source_gap_scope_is_independent_of_observer_wall(tmp_path,hour,minute,expected):
    day='2026-11-02'
    base=timestamp(day,9,30)
    now=timestamp(day,hour,minute)
    stale=event(timestamp(day,0),offset_ms=0,seq=100,price=29.70,volume=0,amount=0)
    owner=ProcessOwner(tmp_path/'realtime-split','l1')
    state=SessionState(owner,day)
    wal=open_wal(owner.root/day/'l1-minute-wal-test',stale,LossSink())
    sent,incidents=[],[]
    lane=L1Lane(day=day,symbols=(stale.symbol,),wal=wal,state=state,history=lambda **kwargs:(),io=IdleIO(),
        emit=lambda stream,payload:(sent.append(payload) if stream=='bars' else None) or True,
        incident=lambda *args:incidents.append(args),now_ns=now,
        unit_contract='qmt-l1-native-lots-cny.v1',auction_policy=POLICY)
    def receive(raw,at):lane.ingest(replace(raw,received_at_utc_ns=at),at)
    try:
        # Establish a known cursor so the next input proves an actual gap.
        receive(replace(stale,feed_sequence=98,source_sequence=98),now)
        receive(stale,now)
        receive(event(base,offset_ms=-899000,seq=101,price=29.70,volume=0,amount=0),base-899*NS)
        receive(event(base,offset_ms=-300000,seq=102,price=29.63,volume=8880,amount=26311400),base-300*NS)
        receive(event(base,offset_ms=1000,seq=103,price=29.65,volume=8881,amount=26312400),base+NS)
        auction=next(bar for bar in sent if bar['label_ns']==base)
        assert auction['quality']==expected
        assert any(code=='L1_SEQUENCE_GAP' for code,_,_ in incidents)
        assert not any(code in {'INVALID_SOURCE_TIME','L1_OUTSIDE_TWO_MINUTES'} for code,_,_ in incidents)
    finally:
        wal.close();state.close();owner.close()
