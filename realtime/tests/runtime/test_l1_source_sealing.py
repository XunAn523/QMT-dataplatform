"""ST04: only processed source progress can seal a business window."""
from dataclasses import replace
import pytest
from realtime.split_runtime.protocol import NS, MINUTE, timestamp
from realtime.tests.runtime.test_l1_midday_baseline import midday_lane
from realtime.tests.runtime.test_l1_wal_minute_build import event


def advance(lane,source):
    # Explicit source-progress fixture, not a processing-clock tick.
    lane.source_clock.observe(source,lane.symbols[0])
    lane.tick(timestamp('2026-11-20',16))


def test_sc22_wall_ticks_cannot_seal_or_expire_a_stalled_source(midday_lane):
    lane,receive,sent,incidents,end,storage,loss=midday_lane
    receive(2534,end-2*NS)
    before=(lane.next.copy(),lane._watermark,lane.close_status())
    for wall in (timestamp(lane.day,15,0,3),timestamp(lane.day,16),timestamp('2026-11-20',16)):
        lane.tick(wall)
    assert not sent
    assert (lane.next,lane._watermark,lane.close_status())==before


def test_sc24_source_tail_seals_am_even_if_worker_wall_is_next_day(midday_lane):
    lane,receive,sent,incidents,end,storage,loss=midday_lane
    receive(2534,end-2*NS)
    raw=event(end,offset_ms=3000,seq=2535,price=29.72,volume=307597,amount=915764200)
    lane.ingest(raw,timestamp('2026-11-20',16),admitted_at_ns=timestamp('2026-11-20',16))
    lane.tick(timestamp('2026-11-20',16),midday_ready=True)
    bars=[x for x in sent if x['period']=='1m' and x['label_ns']==end]
    assert len(bars)==1 and bars[0]['close']==29.72 and bars[0]['volume']==1597


def test_sc26_missing_close_source_does_not_close_on_wall_clock(midday_lane):
    lane,receive,sent,incidents,end,storage,loss=midday_lane
    close=timestamp(lane.day,15)
    lane.next[lane.symbols[0]]=lane.ends.index(close)
    raw=event(close,offset_ms=0,seq=2534,price=29.73,volume=307252,amount=914737900)
    lane.ingest(raw,close,admitted_at_ns=close)
    lane.tick(timestamp(lane.day,16))
    assert not sent and not lane.source_clock.closed
    assert lane.close_status()['phase']=='OPEN'
    advance(lane,close+3*NS)
    assert len([x for x in sent if x['period']=='1m' and x['label_ns']==close])==1
    assert lane.close_status()['phase']=='DRAINED'


def test_sc16_sc27_source_fence_does_not_overtake_accepted_input(midday_lane):
    lane,receive,sent,incidents,end,storage,loss=midday_lane
    receive(2534,end-2*NS)
    raw=event(end,offset_ms=3000,seq=2535,price=29.72,volume=307597,amount=915764200)
    lane.ingest(raw,end+3*NS,admitted_at_ns=end+3*NS)
    lane.tick(end+3*NS,midday_ready=False,close_ready=False)
    assert not sent
    lane.tick(timestamp('2026-11-20',16),midday_ready=True,close_ready=True)
    assert len([x for x in sent if x['period']=='1m' and x['label_ns']==end])==1


def test_sc20_source_progress_fills_idle_minute_without_wall_expiry(midday_lane):
    from realtime.intraday_quote_bars.rollup import CARRY_FORWARD_POLICY
    lane,receive,sent,incidents,end,storage,loss=midday_lane
    lane.empty_minute_policy=CARRY_FORWARD_POLICY
    receive(2534,end-2*NS)
    advance(lane,end+3*NS)
    pm=timestamp(lane.day,13)
    advance(lane,pm+63*NS)
    bar=next(x for x in sent if x['period']=='1m' and x['label_ns']==pm+60*NS)
    assert bar['open']==bar['high']==bar['low']==bar['close']==29.73
    assert bar['volume']==bar['amount']==0 and bar['contains_carry_forward']
