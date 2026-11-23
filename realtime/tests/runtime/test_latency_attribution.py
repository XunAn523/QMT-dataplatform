"""Offline fixtures only. No production connection or SDK activation."""
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import time
from types import SimpleNamespace

import pytest
from realtime.runtime import latency_attribution as a
from realtime.runtime.live_stages import QmtSourceLivePublisher
from realtime.tests.runtime.test_live_stages import fact, Publisher


@pytest.fixture(autouse=True)
def linux_clock_fixture(monkeypatch):
    monkeypatch.setattr(a.time,'get_clock_info',lambda name:SimpleNamespace(
        implementation='clock_gettime(CLOCK_MONOTONIC)',resolution=1e-9))


def probe(tmp_path,monkeypatch,**kwargs):
    p=a.AttributionProbe('qmt-source','owner',tmp_path,1,2**63-1,boot_id='test',**kwargs)
    monkeypatch.setattr(p,'active',lambda:True)
    return p


def test_source_publisher_stays_frozen_without_diagnostic_activation(tmp_path,monkeypatch):
    raw=fact();off=Publisher();on=Publisher()
    monkeypatch.setattr(a,'_PROBE',None)
    QmtSourceLivePublisher(off).publish(raw)
    p=probe(tmp_path,monkeypatch);monkeypatch.setattr(a,'_PROBE',p)
    now=time.monotonic_ns();a.source_boundaries(now-300,now-200,now-100)
    QmtSourceLivePublisher(on).publish(raw);a.clear_source_boundaries()
    assert off.messages[0].binary_header==on.messages[0].binary_header
    assert off.messages[0].binary_payload==on.messages[0].binary_payload
    # Only derived worker hooks were integrated. Original source continues to
    # run its separately pinned production release; never add its hook here.
    assert p.counts['observed']==0


def test_queue_eviction_preserves_exact_counters(tmp_path,monkeypatch):
    p=probe(tmp_path,monkeypatch,capacity=1,sample_mod=1)
    a.source_boundaries(100,200,300)
    for seq in (1,2):p.source_sent(replace(fact(),source_sequence=seq),1_000_100)
    assert p.counts['observed']==2 and p.counts['ge_1ms']==2
    assert p.counts['trace_evicted']==1 and len(p.queue)==1
    assert next(iter(p.stats.values()))['callback_to_source_send']['n']==2


def test_hot_observation_does_not_wait_or_write(tmp_path,monkeypatch):
    p=probe(tmp_path,monkeypatch,sample_mod=1)
    a.source_boundaries(100,200,300)
    monkeypatch.setattr(Path,'open',lambda *args,**kw: (_ for _ in ()).throw(AssertionError('hot file I/O')))
    with p.lock:p.source_sent(fact(),400)
    assert p.counts['observed']==1 and p.counts['trace_evicted']==1


def test_worker_retains_feed_symbol_and_exact_boundaries(tmp_path,monkeypatch):
    p=probe(tmp_path,monkeypatch,sample_mod=1)
    raw=replace(fact(),metadata={'received_at_mono_ns':100})
    p.worker_finished(raw,800100,850100,900100,950100,1000100,cpu_ns=200000)
    assert p.counts['ge_1ms']==1
    row=p.queue[0]
    assert row['feed_kind']==raw.feed_kind.value and row['symbol']==raw.symbol
    assert row['timestamps_ns']['callback_enter']==100
    assert row['thread_cpu_ns']==200000


def test_nonmonotonic_is_invalid_not_fabricated(tmp_path,monkeypatch):
    p=probe(tmp_path,monkeypatch);a.source_boundaries(100,300,200)
    p.source_sent(fact(),400)
    assert p.counts['invalid']==1 and p.counts['observed']==0


def test_sealed_trace_and_group_counter_snapshot(tmp_path,monkeypatch):
    p=probe(tmp_path,monkeypatch,sample_mod=1);a.source_boundaries(100,200,300)
    p.source_sent(fact(),400);p.flush();p.seal()
    status=json.loads((p.root/'status.json').read_text())
    assert status['counter_snapshot_consistent'] and status['counts']['observed']==1
    assert status['stats'] and not status['complete_population']
    m=json.loads((p.root/'manifest.jsonl').read_text())
    assert hashlib.sha256((p.root/m['file']).read_bytes()).hexdigest()==m['sha256']


def test_trace_budget_disables_capture_not_market_path(tmp_path,monkeypatch):
    p=probe(tmp_path,monkeypatch,sample_mod=1);a.source_boundaries(100,200,300)
    p.source_sent(fact(),400);p.counts['retained_bytes']=p.byte_budget
    p.flush();assert p.disabled and p.counts['trace_evicted']==1
    p.source_sent(fact(),400);assert p.counts['observed']==2


def test_other_roles_never_activate_trace(monkeypatch,tmp_path):
    monkeypatch.setenv('DATA_PLATFORM_LATENCY_ATTRIBUTION_ROOT',str(tmp_path/'never'))
    assert a.configure_from_env('raw-worker','r0') is None
    assert not (tmp_path/'never').exists()


def test_outside_window_does_not_collect(tmp_path):
    p=a.AttributionProbe('qmt-source','owner',tmp_path,1,2,boot_id='test')
    a.source_boundaries(100,200,300);p.source_sent(fact(),400)
    assert not p.queue and p.counts['observed']==0


def test_different_clock_implementations_fail_closed(tmp_path,monkeypatch):
    monkeypatch.setattr(a.time,'get_clock_info',lambda name:SimpleNamespace(implementation=name,resolution=1e-9))
    with pytest.raises(ValueError,match='clock_implementation_mismatch'):
        a.AttributionProbe('qmt-source','owner',tmp_path,1,2,boot_id='test')


def test_existing_stage_counters_do_not_allocate_discarded_defaults(tmp_path, monkeypatch):
    p = probe(tmp_path, monkeypatch)
    p.disabled = True  # Count every event without constructing a trace row.
    points = {'callback_enter': 100, 'source_send_begin': 200}
    p._observe(fact(), points)
    stats = next(iter(p.stats.values()))
    stage = stats['callback_to_source_send']
    buckets = stage['buckets']

    def forbidden_default(*args, **kwargs):
        raise AssertionError('discarded hot counter default')

    monkeypatch.setattr(a, 'dict', forbidden_default, raising=False)
    p._observe(fact(), points)
    assert p.counts['observed'] == 2
    assert stats['callback_to_source_send'] is stage
    assert stage['buckets'] is buckets and stage['n'] == 2


@pytest.mark.parametrize('duration', [1, *[n + delta for n in a.BOUNDS for delta in (-1, 0, 1)]])
def test_histogram_preserves_inclusive_boundaries_and_strict_counts(tmp_path, monkeypatch, duration):
    p = probe(tmp_path, monkeypatch)
    p.disabled = True
    p._observe(fact(), {'callback_enter': 100, 'source_send_begin': 100 + duration})
    stage = next(iter(p.stats.values()))['callback_to_source_send']
    expected = next((i for i, bound in enumerate(a.BOUNDS) if duration <= bound), len(a.BOUNDS))
    assert stage == dict(n=1, sum_ns=duration, max_ns=duration,
                         ge_1ms=int(duration >= 1_000_000), ge_2ms=int(duration >= 2_000_000),
                         buckets=[int(i == expected) for i in range(10)])
