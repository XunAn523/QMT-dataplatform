"""ST05: lifecycle observations cannot authorize or disqualify source recovery."""
from copy import deepcopy
import pytest
from realtime.split_runtime.l1 import L1Lane
from realtime.split_runtime.protocol import NS,timestamp
from realtime.split_runtime.l1_source_clock import STATE_KEY
from realtime.tests.runtime.test_l1_midday_baseline import midday_lane
from realtime.tests.runtime.l1_source_fixtures import source_tick


def seal(f):
    lane,receive,sent,incidents,end,storage,loss=f
    receive(2534,end-2*NS)
    receive(2535,end+NS,volume=307597,amount=915764200)
    source_tick(lane,end+3*NS);lane.tick(timestamp('2026-11-20',16))
    return lane


def reopen(lane,wall):
    return L1Lane(day=lane.day,symbols=lane.symbols,wal=lane.wal,state=lane.state,
        history=lane.history,io=lane.io,emit=lane.emit,incident=lane.incident,now_ns=wall,
        process_started_at_ns=wall,unit_contract=lane.unit_contract,publish_raw=False)


@pytest.mark.parametrize('wall',[timestamp('2026-11-10',8),timestamp('2026-11-11',9),
    timestamp('2026-11-11',13),timestamp('2026-11-11',16),timestamp('2026-11-20',16)])
def test_sc30_lunch_proof_and_restore_do_not_compare_lifecycle_wall(midday_lane,wall):
    lane=seal(midday_lane);symbol=lane.symbols[0]
    assert lane.prepare_stop(wall,drained=True)[symbol]['mode']=='CHECKPOINTED'
    checkpoint=lane.state.get('l1-lunch-resume:'+symbol)
    assert checkpoint['schema']=='l1-lunch-resume.v2'
    assert checkpoint['stopped_at_ns']==wall
    assert checkpoint['source_timeline']['max_source_time_ns']==timestamp(lane.day,11,30,3)
    restored=reopen(lane,wall)
    assert restored.resume_status()[symbol]['checkpoint_accepted']
    assert restored.source_clock.snapshot()==lane.source_clock.snapshot()
    assert restored._last_sequence==lane._last_sequence


def test_sc32_old_wall_checkpoint_cannot_fabricate_source_progress(midday_lane):
    lane=midday_lane[0];symbol=lane.symbols[0]
    lane.state.put('l1-lunch-resume:'+symbol,dict(schema='l1-lunch-resume.v1',consumed_at_ns=None))
    restored=reopen(lane,timestamp('2026-11-20',16))
    assert restored.source_clock.max_source_time_ns is None
    assert not restored.resume_status()[symbol]['checkpoint_accepted']
    assert not restored._gap_minutes


def test_sc33_corrupt_source_timeline_cannot_be_silently_rebound_to_wall(midday_lane):
    lane=seal(midday_lane)
    saved=lane.state.get(STATE_KEY)
    assert saved is not None
    saved=deepcopy(saved);saved['closed']=True;lane.state.put(STATE_KEY,saved)
    with pytest.raises(ValueError):reopen(lane,timestamp(lane.day,8))
