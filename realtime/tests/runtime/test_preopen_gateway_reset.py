from dataclasses import replace
from types import SimpleNamespace

import pytest
import time

from realtime.maintenance.preopen_reset import ENV,POLICY
from realtime.original_public_gateway import OriginalLatest
from realtime.function_public_gateway import FunctionPool
from realtime.split_runtime.protocol import timestamp
from realtime.streaming.contracts import FeedKind
from realtime.tests.runtime.test_original_public_gateway import fact

DAY='2026-11-10'


@pytest.mark.parametrize('role,feed',[('l1',FeedKind.L1_TICK),('l2',FeedKind.L2_ORDER)])
def test_morning_clears_raw_latest_without_restarting_or_resetting_connection_budget(monkeypatch,role,feed):
    monkeypatch.setenv(ENV,POLICY)
    now=[timestamp(DAY,8,49)]
    monkeypatch.setattr('time.time_ns',lambda:now[0])
    core=OriginalLatest(role=role,l1_symbols=('600900.SH',),l2_symbols=('600900.SH',))
    core.pool.active=2
    raw=replace(fact(feed),received_at_utc_ns=now[0])
    assert core.ingest(raw,authorized=True)
    assert core.pool.values
    now[0]=timestamp(DAY,8,50)
    assert core.cleanup(now[0])
    assert not core.pool.values and not core.raw.latest and core.pool.active==2
    assert not core.ingest(raw,authorized=True)  # replayed XPUB cache is not a new SDK callback
    fresh=replace(raw,source_sequence=2,feed_sequence=2,received_at_utc_ns=now[0]+1,
        metadata={**raw.metadata,'received_at_mono_ns':time.monotonic_ns()})
    assert core.ingest(fresh,authorized=True)
    assert not core.cleanup(now[0]+2)
    assert core.pool.values


@pytest.mark.parametrize('role,stream',[('l1_features','l1_tick'),('l2_features','l2_book')])
def test_function_morning_reset_rejects_old_ipc_epoch_but_keeps_clients(monkeypatch,role,stream):
    monkeypatch.setenv(ENV,POLICY)
    now=[timestamp(DAY,8,49)]
    monkeypatch.setattr('time.time_ns',lambda:now[0])
    core=FunctionPool(role)
    core.pool.active=1
    lane=role[:2]
    value=dict(kind='data',stream=stream,payload=dict(symbol='600900.SH',source_generation=1,book_sequence=1),cache_reset_epoch_ns=0)
    def message(value):return SimpleNamespace(topic='split.'+lane,producer_replica_id='split-'+lane,producer_boot_epoch='test-owner',
        gap_start=None,payload=value,received_mono_ns=1)
    core.deliver(message(value))
    assert core.pool.values
    now[0]=timestamp(DAY,8,50)
    core.maintain()
    assert not core.pool.values and core.pool.active==1
    core.deliver(message(value))
    assert not core.pool.values
    core.deliver(message(dict(value,cache_reset_epoch_ns=now[0])))
    assert core.pool.values
