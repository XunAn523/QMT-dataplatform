"""SC01/SC47 compare real WAL and Bar results, not only a clock helper."""
from realtime.split_runtime.infra import ProcessOwner,SessionState
from realtime.split_runtime.l1 import L1Lane,pack_fact
from realtime.split_runtime.protocol import NS,timestamp,labels
from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
from realtime.tests.runtime.test_l1_minute_wal import LossSink,open_wal
from realtime.tests.runtime.test_l1_no_update_recovery import ConfirmingStorage
from realtime.tests.runtime.test_l1_wal_minute_build import event


def run(path,shift):
    day='2026-11-11';base=timestamp(day,13,4);end=base+60*NS
    previous=event(base,offset_ms=-1000,seq=560,price=10,volume=100,amount=1000)
    owner=ProcessOwner(path/'realtime-split','l1');state=SessionState(owner,day)
    state.put('baseline:'+previous.symbol,pack_fact(project_l1_snapshot(previous).fact))
    state.put('next:'+previous.symbol,labels(day).index(end))
    wal=open_wal(owner.root/day/'l1-minute-wal-test',previous,LossSink())
    sent=[];io=ConfirmingStorage()
    lane=L1Lane(day=day,symbols=(previous.symbol,),wal=wal,state=state,history=None,io=io,
        emit=lambda stream,value:sent.append((stream,value)) or True,incident=lambda *x:None,
        now_ns=base+shift,unit_contract='qmt-l1-native-lots-cny.v1',publish_raw=False)
    try:
        for offset,seq,price,volume,amount in ((1000,561,10.5,102,1021),(3000,562,11,103,1032),(60000,563,9,104,1041)):
            raw=event(base,offset_ms=offset,seq=seq,price=price,volume=volume,amount=amount)
            lane.ingest(raw,base+offset*1_000_000+shift,admitted_at_ns=base+shift)
        lane.tick(end+shift)
        return dict(publications=sent,source=lane.source_clock.snapshot(),next=dict(lane.next),
            wal=wal.snapshot(previous.symbol,base//(60*NS))[1],gaps=sorted(lane._gap_minutes),closing=lane.close_status())
    finally:wal.close();state.close();owner.close()


def test_identical_real_inputs_have_identical_business_results_for_all_wall_offsets(tmp_path):
    shifts=(0,-1_000_000,1_000_000,-NS,NS,-3600*NS,3600*NS,-86400*NS,86400*NS)
    expected=run(tmp_path/'base',0)
    assert len(expected['publications'])==1 and expected['publications'][0][1]['volume']==3
    for index,shift in enumerate(shifts[1:]):
        assert run(tmp_path/str(index),shift)==expected


def test_monitor_phase_never_falls_back_to_observation_wall():
    from realtime.split_runtime.monitor_contracts import sample_source_time_ns
    source=timestamp('2026-11-04',10)
    sample=dict(sampled_at_utc_ns=timestamp('2026-11-05',16),source_timeline=dict(
        schema='l2-source-timeline.v1',policy_revision='l2-source-time-only.v1',
        day='2026-11-04',max_source_time_ns=source,closed=False))
    assert sample_source_time_ns(sample)==source
    assert sample_source_time_ns(dict(sampled_at_utc_ns=source)) is None
