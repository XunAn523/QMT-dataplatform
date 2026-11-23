"""Deterministic boundaries; no SDK, production sockets, or timing sleeps."""
from dataclasses import replace
from types import SimpleNamespace

import realtime.split_runtime.l2 as module
from realtime.split_runtime.protocol import timestamp
from realtime.streaming.contracts import FeedKind, L2BookEvent, PriceLevel
from realtime.tests.streaming.test_l2_book import _raw


def run(monkeypatch, callback=5_000_000):
    ticks=iter((5_000_000,5_100_000,5_300_000,5_350_000,6_350_000,6_450_000,6_650_000,6_750_000))
    monkeypatch.setattr(module.time,'perf_counter_ns',lambda:next(ticks))
    moment=timestamp('2026-11-04',10)
    raw=_raw(1,1,FeedKind.L2_QUOTE,L2BookEvent(event_time_ns=moment,kind='quote',
        bids=(PriceLevel(10,100),),asks=(PriceLevel(11,100),)))
    raw=replace(raw,metadata={**raw.metadata,'received_at_mono_ns':callback})
    lane=module.L2Lane(day='2026-11-04',symbols=(raw.symbol,),
        admission=SimpleNamespace(accept=lambda **_:True),emit=lambda *_:True,
        persist=lambda *_:True,incident=lambda *_:None)
    lane.epoch=raw.source_session_id,raw.source_generation
    lane.ingest(raw,moment)
    return lane


def test_exact_stages_sum_to_worker_time_and_equal_1ms_fails(monkeypatch):
    lane=run(monkeypatch,callback=3_000_000)
    stats=lane.stats
    expected=dict(raw_projection=100_000,normalize=200_000,admission=50_000,
        fit=1_000_000,book_projection=100_000,publication_attempt=200_000)
    for name,duration in expected.items():
        assert stats[f'stage_{name}_count']==1
        assert stats[f'stage_{name}_max_ns']==stats[f'stage_{name}_total_ns']==duration
        assert stats[f'stage_{name}_ge_1ms']==int(duration>=1_000_000)
    assert sum(expected.values())==stats['worker_max_ns']==1_650_000
    assert stats['stage_callback_to_worker_max_ns']==2_000_000
    assert stats['callback_max_ns']==3_650_000
    assert stats['worker_ge_1ms']==1 and stats['callback_ge_1ms']==1


def test_missing_or_future_callback_never_creates_a_fake_queue_measurement(monkeypatch):
    lane=run(monkeypatch,callback=9_000_000)
    assert lane.stats['callback_missing']==1
    assert lane.stats['stage_callback_to_worker_count']==0
    assert lane.stats['stage_fit_count']==1
