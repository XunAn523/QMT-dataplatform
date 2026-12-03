"""Atomic cold initialization, failure rollback and existing-data restart contracts."""
import sqlite3
from contextlib import closing
import pytest
from realtime.split_runtime.infra import ProcessOwner,SessionState
from realtime.tests.runtime.test_l1_minute_wal import records,open_wal,LossSink


@pytest.fixture(params=['session','wal'])
def storage(request,tmp_path):
    owner=ProcessOwner(tmp_path/'realtime-split','l1')
    raw,minute,items=records(1)
    if request.param=='session':
        factory=lambda:SessionState(owner,'2026-11-10')
        path=owner.root/'2026-11-10/l1.sqlite3'
        denied='outbox'
    else:
        factory=lambda:open_wal(tmp_path/'l1-minute-wal-initialization',raw,LossSink())
        path=tmp_path/'l1-minute-wal-initialization/l1-minute.sqlite3'
        denied='auction_consumed'
    try:yield request.param,factory,path,denied,(raw,minute,items)
    finally:owner.close()


def test_one_durable_initialization_transaction_and_restart(storage,monkeypatch):
    kind,factory,path,_,payload=storage
    original=sqlite3.connect;sql=[]
    def connect(*args,**kwargs):
        db=original(*args,**kwargs)
        db.set_trace_callback(lambda statement:sql.append((statement.strip().rstrip(';'),db.in_transaction)))
        return db
    with monkeypatch.context() as patch:
        patch.setattr(sqlite3,'connect',connect)
        value=factory()
    try:
        initial=list(sql)
        assert sum(s.startswith('BEGIN') for s,_ in initial)==1
        assert sum(s=='COMMIT' for s,_ in initial)==1
        assert all(active for s,active in initial if s.startswith(('CREATE','INSERT')))
        db=value.db if kind=='session' else value._db
        assert not db.in_transaction
        assert db.execute('PRAGMA synchronous').fetchone()[0]==2
        assert db.execute('PRAGMA journal_mode').fetchone()[0]=='delete'
        if kind=='session':value.put('retained',{'sequence':37})
        else:
            raw,minute,items=payload;value.advance(minute);assert value.append(items[0])
    finally:value.close()
    with closing(factory()) as reopened:
        if kind=='session':assert reopened.get('retained')=={'sequence':37}
        else:assert reopened.facts(raw.symbol,minute)==items


@pytest.mark.parametrize('failure',['schema','commit'])
def test_incomplete_initialization_rolls_back_and_can_restart(storage,monkeypatch,failure):
    _,factory,path,denied,_=storage
    original=sqlite3.connect
    def connect(*args,**kwargs):
        db=original(*args,**kwargs)
        def authorize(action,arg1,arg2,database,trigger):
            reject=(failure=='schema' and action==sqlite3.SQLITE_CREATE_TABLE and arg1==denied
                    or failure=='commit' and action==sqlite3.SQLITE_TRANSACTION and arg1=='COMMIT')
            return sqlite3.SQLITE_DENY if reject else sqlite3.SQLITE_OK
        db.set_authorizer(authorize)
        return db
    with monkeypatch.context() as patch:
        patch.setattr(sqlite3,'connect',connect)
        with pytest.raises(sqlite3.DatabaseError):factory()
    with closing(original(path)) as check:
        assert check.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()==[]
        assert check.execute('PRAGMA integrity_check').fetchone()[0]=='ok'
    with closing(factory()) as reopened:
        db=getattr(reopened,'db',None) or reopened._db
        assert db.execute('PRAGMA integrity_check').fetchone()[0]=='ok'
