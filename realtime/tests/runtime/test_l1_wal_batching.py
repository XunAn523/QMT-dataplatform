from realtime.tests.runtime.l1_source_fixtures import source_tick
"""Read-only WAL snapshots, bounded projection reuse and durable ready groups."""
from dataclasses import replace
import sqlite3
import pytest

from realtime.tests.runtime.test_l1_minute_wal import records, open_wal, LossSink
from realtime.intraday_quote_bars import l1_minute_wal as module


def test_snapshot_is_consistent_read_while_other_connection_holds_reserved_lock(tmp_path):
    raw, minute, facts = records(2)
    wal = open_wal(tmp_path / 'l1-minute-wal-read', raw, LossSink())
    wal.advance(minute)
    for fact in facts: wal.append(fact)
    other = sqlite3.connect(wal._root / 'l1-minute.sqlite3', timeout=.1)
    commands = []
    wal._db.set_trace_callback(commands.append)
    try:
        other.execute('BEGIN IMMEDIATE')
        assert wal.snapshot(raw.symbol, minute)[0] == facts
        assert not any('BEGIN IMMEDIATE' in c for c in commands)
    finally:
        other.rollback()
        other.close()
        wal.close()


def test_projection_cache_reuses_validated_facts_and_detects_changed_payload(tmp_path, monkeypatch):
    raw, minute, facts = records(2)
    wal = open_wal(tmp_path / 'l1-minute-wal-cache', raw, LossSink())
    wal.advance(minute)
    for fact in facts: wal.append(fact)
    calls = []
    original = module.decode_buffered_l1
    def decode(record):
        calls.append(record.sequence)
        return original(record)
    monkeypatch.setattr(module, 'decode_buffered_l1', decode)
    try:
        first = wal.snapshot_projected(raw.symbol, minute)
        assert len(calls) == 2
        assert wal.snapshot_projected(raw.symbol, minute) == first
        assert len(calls) == 2
        assert wal.projection_cache_metrics()['bytes'] <= 4 * 1024 * 1024
        wal._db.execute('UPDATE facts SET payload=? WHERE sequence=?', (b'corrupt', facts[0].sequence))
        with pytest.raises(Exception): wal.snapshot_projected(raw.symbol, minute)
    finally:
        wal.close()


def test_ready_group_commits_once_and_recovers_old_format(tmp_path):
    raw, minute, facts = records(3)
    sink = LossSink()
    wal = open_wal(tmp_path / 'l1-minute-wal-batch', raw, sink)
    wal.advance(minute)
    commands = []
    wal._db.set_trace_callback(commands.append)
    assert wal.append_many(facts) == (True, True, True)
    assert sum(c == 'COMMIT' for c in commands) == 1
    wal.close()
    wal = open_wal(tmp_path / 'l1-minute-wal-batch', raw, sink)
    assert wal.facts(raw.symbol, minute) == facts
    wal.close()


def test_bad_later_record_preserves_durable_prefix_and_never_acknowledges_it(tmp_path):
    raw, minute, facts = records(3)
    wal = open_wal(tmp_path / 'l1-minute-wal-prefix', raw, LossSink())
    wal.advance(minute)
    bad = replace(facts[1], payload=b'bad')
    try:
        with pytest.raises(module.MinuteWalBatchError) as error:
            wal.append_many((facts[0], bad, facts[2]))
        assert error.value.committed_prefix == (True,)
        assert wal.facts(raw.symbol, minute) == facts[:1]
        with pytest.raises(ValueError, match='batch bounds'):
            wal.append_many((facts[0],) * 17)
    finally:
        wal.close()


def test_failed_group_commit_never_returns_a_durable_receipt(tmp_path):
    raw, minute, facts = records(2)
    wal = open_wal(tmp_path / 'l1-minute-wal-fsync', raw, LossSink())
    wal.advance(minute)
    original = wal._db
    class FailCommit:
        def __getattr__(self, name): return getattr(original, name)
        def execute(self, sql, *args):
            if sql == 'COMMIT': raise sqlite3.OperationalError('simulated commit failure')
            return original.execute(sql, *args)
    wal._db = FailCommit()
    try:
        with pytest.raises(sqlite3.OperationalError, match='commit failure'):
            wal.append_many(facts)
        wal._db = original
        assert wal.facts(raw.symbol, minute) == ()
    finally:
        wal._db = original
        wal.close()


def test_ordered_lane_uses_ready_group_only_after_full_commit(tmp_path, monkeypatch):
    from realtime.tests.runtime.test_l1_closing_finalization import lane, END, DEADLINE
    from realtime.tests.runtime.test_l1_wal_minute_build import event
    with lane(tmp_path) as (engine, state, first, sent, incidents, io):
        engine.publish_raw = False
        engine.ingest(first, END-500_000_000, admitted_at_ns=END-500_000_000)
        raws = [event(END, offset_ms=offset, seq=seq, price=price, volume=volume, amount=volume*price)
                for offset, seq, price, volume in [(-400,3,12,102), (-300,4,13,104)]]
        committed = []
        append = engine.wal.append_many
        ingest = engine.ingest
        def durable(records):
            result = append(records)
            committed.append(True)
            return result
        def consume(raw, now, **kwargs):
            assert committed and '_prepared' in kwargs
            return ingest(raw, now, **kwargs)
        monkeypatch.setattr(engine.wal, 'append_many', durable)
        monkeypatch.setattr(engine, 'ingest', consume)
        engine.ingest_many(tuple((raw, END-200_000_000) for raw in raws), END-200_000_000)
        assert committed == [True] and not sent
        source_tick(engine,DEADLINE+1)
        bars = [value for stream, value in sent if stream == 'bars']
        assert len(bars) == 1 and bars[0]['close'] == 13


def test_ready_fifo_does_not_wait_cross_epoch_or_exceed_bytes():
    from realtime.split_runtime.l1_pipeline import BoundedFIFO
    fifo = BoundedFIFO(max_items=10, max_bytes=100)
    for value in (1,2,3): assert fifo.offer(value, size=10)
    assert fifo.take_ready(max_items=16,max_bytes=25,predicate=lambda n:n<3) == [1,2]
    assert fifo.take_ready(max_items=16,max_bytes=100,predicate=lambda n:n<3) == []
    assert fifo.take() == 3
    assert fifo.take_ready(max_items=16,max_bytes=100) == []


def test_async_work_duration_is_separate_from_hotpath(monkeypatch):
    import time
    from threading import Event
    from realtime.split_runtime.infra import AsyncLatestIO
    entered, release = Event(), Event()
    ticks = iter((10, 110))
    monkeypatch.setattr(time, 'monotonic_ns', lambda: next(ticks))
    def write(key, value):
        entered.set()
        assert release.wait(1)
        return 'CONFIRMED'
    io = AsyncLatestIO(write)
    try:
        assert io.offer('one', {'value':1})
        assert entered.wait(1)
        assert io.timing_metrics()['count'] == 0
        release.set()
        until = time.monotonic()+1
        while io.timing_metrics()['count'] == 0 and time.monotonic()<until:
            time.sleep(.001)
        metrics = io.timing_metrics()
        assert metrics['count'] == 1 and metrics['max_ns'] == metrics['total_ns'] == 100
        assert metrics['scope'] == 'async_operation_including_decode'
    finally:
        release.set()
        io.close()


def test_postclose_worker_keeps_running_after_owned_wal_is_closed(tmp_path,monkeypatch):
    import time
    from realtime.split_runtime import l1_service as service
    from realtime.split_runtime.infra import ProcessOwner
    from realtime.split_runtime.protocol import timestamp
    from realtime.tests.runtime.test_l1_wal_minute_build import event
    from tests.test_l2_session_admission import calendar
    day='2026-11-02';now=timestamp(day,15,40)
    monkeypatch.setattr(service.time,'time_ns',lambda:now)
    raw=event(timestamp(day,13),offset_ms=1000,seq=1,price=10,volume=1,amount=10)
    owner=ProcessOwner(tmp_path/'realtime-split','l1')
    class Storage:
        backend=object()
        def write(self,*args):return 'CONFIRMED'
    def clean(**kwargs):
        kwargs['close_wal']()
        kwargs['state'].put('cleaned',True)
        return True
    worker=service.L1BarWorker(dict(l1_symbols=(raw.symbol,),calendar=calendar(),unit_contract='UNVERIFIED',
        auction_confirmed=False,baseline_zero_verified=False,cross_session_verified=False),owner,Storage(),lambda *args:None,
        clean_session=clean,offer_exception=lambda *args:True)
    try:
        assert worker.offer(raw,timestamp(day,13,0,2))
        until=time.monotonic()+2
        while not worker.view().get('cleaned') and time.monotonic()<until:
            time.sleep(.01)
        assert worker.view().get('cleaned') and not worker.view()['failed']
        time.sleep(1.1)
        assert not worker.view()['failed'],worker.view()
    finally:
        worker.close();owner.close()
