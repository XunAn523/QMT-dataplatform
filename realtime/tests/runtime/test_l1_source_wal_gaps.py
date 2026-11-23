"""ST03: a transport gap is located by source evidence, never observer time."""
import pytest
from realtime.split_runtime.protocol import MINUTE, NS, timestamp
from realtime.tests.runtime.test_l1_midday_baseline import midday_lane
from realtime.tests.runtime.test_l1_wal_minute_build import event


@pytest.mark.parametrize('wall',[timestamp('2026-11-10',8),timestamp('2026-11-11',16),timestamp('2026-11-20',13)])
def test_sc17_gap_uses_last_source_minute_and_records_unknown_end(midday_lane,wall):
    lane,receive,sent,incidents,end,storage,loss=midday_lane
    receive(2534,end-2*NS)
    lane.gap(None,'SOURCE_TRANSPORT_GAP',wall)
    row=lane.state.get('l1-last-gap:'+lane.symbols[0])
    assert row['at_ns']==end-2*NS and row['source_end_ns'] is None
    assert row['observed_at_ns']==wall
    assert lane._gap_minutes=={(lane.symbols[0],(end-2*NS)//MINUTE)}


def test_sc17_pre_source_gap_does_not_invent_a_wall_minute(midday_lane):
    lane,receive,sent,incidents,end,storage,loss=midday_lane
    lane.gap(None,'NO_SOURCE_YET',timestamp('2026-11-20',16))
    assert lane.state.get('l1-last-gap:'+lane.symbols[0])['at_ns'] is None
    assert not lane._gap_minutes
    receive(2534,end-2*NS)
    assert (lane.symbols[0],(end-2*NS)//MINUTE) in lane._gap_minutes


def test_sc14_cross_minute_uses_source_cursor_not_wall(midday_lane):
    lane,receive,sent,incidents,end,storage,loss=midday_lane
    raw=event(end,offset_ms=0,seq=2534,price=29.73,volume=307252,amount=914737900)
    lane.ingest(raw,end-1_000_000)
    assert lane._watermark==end//MINUTE
    assert not [c for c,_,_ in incidents if c=='L1_OUTSIDE_TWO_MINUTES']


def test_sc15_late_source_cannot_roll_back_wal_minute(midday_lane):
    lane,receive,sent,incidents,end,storage,loss=midday_lane
    receive(2534,end+NS)
    receive(2535,end-NS)
    assert lane._watermark==end//MINUTE
    assert lane.source_clock.max_source_time_ns==end+NS
