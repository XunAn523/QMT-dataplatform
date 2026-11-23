from pathlib import Path
import sqlite3

import pytest

from realtime.maintenance.preopen_cache import clear_lane_cache
from realtime.split_runtime.infra import ProcessOwner,SessionState
from realtime.split_runtime.storage import ExceptionLog,RealtimeStorage
from realtime.split_runtime.protocol import timestamp
from realtime.tests.runtime.test_l1_minute_wal import open_wal,LossSink
from realtime.tests.runtime.test_l1_wal_minute_build import event

DAY='2026-11-10'


def seed(owner,day):
    state=SessionState(owner,day);state.put('cached',{'old':True});state.flush_updates();state.close()


def test_morning_purge_is_scoped_reopens_today_and_preserves_anomalies_future_and_other_lane(tmp_path):
    owner=ProcessOwner(tmp_path/'realtime-split','l1')
    other=ProcessOwner(owner.root,'l2')
    for day in ('2026-11-09',DAY,'2026-11-11'):seed(owner,day)
    seed(other,DAY)
    exceptions=ExceptionLog(owner);incident=exceptions.record(DAY,'KEEP')
    unrelated=owner.root/'unrelated';unrelated.write_text('keep')
    raw=event(timestamp(DAY,9,15),offset_ms=1000,seq=1,price=10,volume=0,amount=0)
    wal=open_wal(owner.root/DAY/'l1-minute-wal-test',raw,LossSink());wal.close()
    try:
        result=clear_lane_cache(owner,timestamp(DAY,8,50),writers_joined=True,clock=lambda:timestamp(DAY,8,50))
        assert result['session_files']==2 and result['wal_files']==1
        current=SessionState(owner,DAY)
        assert current.get('cached') is None and not current.get('cleaned',False)
        current.put('new',True);current.flush_updates();current.close()
        assert not (owner.root/'2026-11-09'/'l1.sqlite3').exists()
        for selected,day in ((owner,'2026-11-11'),(other,DAY)):
            state=SessionState(selected,day);assert state.get('cached')['old'];state.close()
        assert exceptions.pending()[0]['incident_id']==incident['incident_id'] and unrelated.read_text()=='keep'
    finally:exceptions.close();other.close();owner.close()


def test_unjoined_writers_or_trading_time_cannot_purge(tmp_path):
    owner=ProcessOwner(tmp_path/'realtime-split','l2');seed(owner,DAY)
    try:
        for now,joined in ((timestamp(DAY,8,50),False),(timestamp(DAY,9,15),True)):
            with pytest.raises(ValueError):clear_lane_cache(owner,now,writers_joined=joined,clock=lambda:now)
        state=SessionState(owner,DAY);assert state.get('cached');state.close()
    finally:owner.close()


def test_unknown_wal_prevents_any_earlier_session_mutation(tmp_path):
    owner=ProcessOwner(tmp_path/'realtime-split','l1');seed(owner,DAY)
    wal=owner.root/DAY/'l1-minute-wal-unknown';wal.mkdir();(wal/'ownership.json').write_text('{"schema":"unknown"}')
    try:
        with pytest.raises(ValueError):clear_lane_cache(owner,timestamp(DAY,8,50),writers_joined=True,clock=lambda:timestamp(DAY,8,50))
        state=SessionState(owner,DAY);assert state.get('cached');state.close()
    finally:owner.close()


def test_clickhouse_reset_requires_join_and_uses_only_realtime_bar_table():
    class Backend:
        _database='data_platform_realtime'
        def __init__(self):self.queries=[]
        def _query(self,sql,*args):self.queries.append(sql);return '0\n'
        def read_hashes(self,*args):raise AssertionError('no market write')
        def insert_minute(self,*args):raise AssertionError('no market write')
    from contextlib import nullcontext
    class Fence:
        def hold(self):return nullcontext()
    b=Backend();storage=RealtimeStorage(b,Fence())
    with pytest.raises(ValueError):storage.clear_preopen(timestamp(DAY,8,50),io_joined=False)
    storage.clear_preopen(timestamp(DAY,8,50),io_joined=True)
    assert b.queries==['TRUNCATE TABLE data_platform_realtime.l1_bars',
                       'SELECT count() FROM data_platform_realtime.l1_bars FORMAT TabSeparated']
