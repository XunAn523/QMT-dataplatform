"""Durability barriers must precede publication and external persistence."""
from contextlib import contextmanager
from decimal import Decimal
import json
import sqlite3

import pytest

from realtime.intraday_quote_bars.emit_coordinator import emit_minute
from realtime.intraday_quote_bars.rollup import MinuteBar
from realtime.split_runtime.infra import ProcessOwner, SessionState
from realtime.split_runtime.protocol import timestamp
from realtime.tests.runtime.test_l1_minute_wal import LossSink, open_wal, records


@contextmanager
def state_at(tmp_path):
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    state = SessionState(owner, '2026-11-04')
    try: yield state
    finally: state.close(); owner.close()


def keys():
    return tuple(dict(trading_date='2026-11-04', symbol='600900.SH', period=p,
                      label_ns=timestamp('2026-11-04', 14))
                 for p in ('1m', '5m', '15m', '30m', '60m'))


def test_window_reservations_commit_once_and_are_visible_to_independent_reader(tmp_path):
    with state_at(tmp_path) as state:
        sql = []; state.db.set_trace_callback(sql.append)
        assert state.reserve_many(keys()) == (True,) * 5
        assert sum(s == 'COMMIT' for s in sql) == 1
        with sqlite3.connect(state.path.as_uri() + '?mode=ro', uri=True) as other:
            assert other.execute('SELECT count(*) FROM decisions').fetchone()[0] == 5
        assert state.reserve_many(keys()) == (False,) * 5


def test_batch_rollback_does_not_undo_already_durable_publication_reservation(tmp_path):
    with state_at(tmp_path) as state:
        with pytest.raises(RuntimeError, match='after publication'):
            with state.batch_updates():
                state.put('before', 1)
                assert state.reserve_many(keys()) == (True,) * 5
                state.put('after', 2)
                raise RuntimeError('after publication')
        assert state.get('before') == 1
        assert state.get('after') is None
        assert state.reserve_many(keys()) == (False,) * 5
        assert not state.db.in_transaction


def test_flush_makes_outbox_durable_before_async_write_admission(tmp_path):
    with state_at(tmp_path) as state:
        with state.batch_updates():
            state.enqueue('minute', {'revision': 1})
            state.flush_updates()
            with sqlite3.connect(state.path.as_uri() + '?mode=ro', uri=True) as other:
                value = other.execute('SELECT v FROM outbox WHERE k=?', ('minute',)).fetchone()[0]
                assert json.loads(value) == {'revision': 1}
        assert state.pending()[0][1] == {'revision': 1}


def test_pure_metadata_updates_share_one_commit_and_failure_rolls_back(tmp_path):
    with state_at(tmp_path) as state:
        sql=[]; state.db.set_trace_callback(sql.append)
        with state.batch_updates():
            for index in range(20): state.put(str(index), index)
        assert sum(s == 'COMMIT' for s in sql) == 1
        with pytest.raises(ValueError):
            with state.batch_updates():
                state.put('aborted', 1)
                raise ValueError('rollback')
        assert state.get('aborted') is None


def test_emission_reserves_all_due_windows_durably_before_first_send(tmp_path):
    with state_at(tmp_path) as state:
        price=Decimal(10)
        current=MinuteBar('600900.SH','2026-11-04',timestamp('2026-11-04',14),1,
            price,price,price,price,None,None,'PARTIAL',False,1)
        sent=[]
        def send(period, bar):
            with sqlite3.connect(state.path.as_uri()+'?mode=ro',uri=True) as other:
                assert other.execute('SELECT count(*) FROM decisions').fetchone()[0]==5
            sent.append(period)
            return True
        with state.batch_updates():
            result=emit_minute(current=current,periods=(5,15,30,60),gate=state,
                history=lambda **kwargs: pytest.fail('unverified units must not read history'),
                send=send,persist=lambda bar:True)
        assert sent==['1m']
        assert result.suppressed==('5m','15m','30m','60m')
        assert state.reserve_many(keys())==(False,)*5


def test_normal_wal_append_does_not_enumerate_eviction_candidates_below_budget(tmp_path):
    raw,minute,items=records(2)
    wal=open_wal(tmp_path/'l1-minute-wal-test',raw,LossSink())
    try:
        wal.advance(minute)
        sql=[];wal._db.set_trace_callback(sql.append)
        assert wal.append(items[0]) and wal.append(items[1])
        assert not any('FROM facts ORDER BY minute, source_time_ns, sequence' in s for s in sql)
        assert wal.facts(raw.symbol,minute)==items
    finally:wal.close()


def test_failed_reservation_commit_rolls_back_all_decisions_and_can_retry(tmp_path):
    with state_at(tmp_path) as state:
        actual=state.db
        class FailOneCommit:
            fail=True
            def __getattr__(self,name):return getattr(actual,name)
            def execute(self,sql,*args):
                if sql=='COMMIT' and self.fail:
                    self.fail=False
                    raise sqlite3.OperationalError('injected commit failure')
                return actual.execute(sql,*args)
        state.db=FailOneCommit()
        with pytest.raises(sqlite3.OperationalError,match='commit failure'):
            state.reserve_many(keys())
        assert actual.execute('SELECT count(*) FROM decisions').fetchone()[0]==0
        assert not actual.in_transaction
        assert state.reserve_many(keys())==(True,)*5


def test_failed_batch_gate_never_falls_back_to_non_durable_publication():
    class Gate:
        def reserve_many(self,keys):raise OSError('not durable')
        def reserve(self,**key):pytest.fail('must not retry via the single gate')
    price=Decimal(10)
    bar=MinuteBar('600900.SH','2026-11-04',timestamp('2026-11-04',14),1,
        price,price,price,price,None,None,'PARTIAL',False,1)
    persisted=[]
    result=emit_minute(current=bar,periods=(5,15,30,60),gate=Gate(),
        history=lambda **kw:pytest.fail('no read'),send=lambda *args:pytest.fail('no send'),
        persist=lambda current:persisted.append(current) or True)
    assert len(result.errors)==5 and all(error.endswith(':GATE_FAILED') for error in result.errors)
    assert not result.sent and result.persistence_queued and persisted==[bar]


def test_legacy_outbox_retry_extension_is_durable_before_external_offer(tmp_path):
    from types import SimpleNamespace
    from realtime.split_runtime.l1 import L1Lane
    raw,minute,items=records(1)
    with state_at(tmp_path) as state:
        wal=open_wal(tmp_path/'l1-minute-wal-test',raw,LossSink())
        offered=[]
        class IO:
            def results(self):return ()
            def offer(self,key,value):
                with sqlite3.connect(state.path.as_uri()+'?mode=ro',uri=True,timeout=.01) as other:
                    stored=json.loads(other.execute('SELECT v FROM outbox WHERE k=?',(key,)).fetchone()[0])
                assert stored==value
                offered.append(value)
                return True
        try:
            engine=L1Lane(day=state.day,symbols=(raw.symbol,),wal=wal,state=state,
                history=SimpleNamespace(),io=IO(),emit=lambda *_:True,incident=lambda *_:None,
                now_ns=timestamp(state.day,13))
            state.enqueue('old-minute',dict(bar={'symbol':raw.symbol},expires_ns=timestamp(state.day,13,1)))
            with state.batch_updates():engine.tick(timestamp(state.day,13,2),decide=False)
            assert len(offered)==1 and offered[0]['expires_ns']==timestamp(state.day,15,40)-1
        finally:wal.close()
