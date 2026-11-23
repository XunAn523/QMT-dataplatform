from realtime.tests.runtime.l1_source_fixtures import source_tick
from dataclasses import replace
import sqlite3
import pytest

from realtime.tests.runtime.test_l1_minute_wal import records,open_wal,LossSink


def test_ready_batch_reads_capacity_once_and_commits_with_full_sync(tmp_path):
    raw,minute,facts=records(10);wal=open_wal(tmp_path/'l1-minute-wal-cost',raw,LossSink(),max_items=20)
    try:
        wal.advance(minute);commands=[];wal._db.set_trace_callback(commands.append)
        assert all(wal.append_many(facts))
        capacity=[sql for sql in commands if 'sum(length(payload))' in sql.lower()]
        assert len(capacity)==1
        assert sum(sql=='COMMIT' for sql in commands)==1
        assert wal._db.execute('PRAGMA synchronous').fetchone()[0]==2
    finally:wal.close()


def test_first_fact_and_watermark_advance_have_one_durable_commit(tmp_path):
    raw,minute,facts=records(1);wal=open_wal(tmp_path/'l1-minute-wal-advance-cost',raw,LossSink())
    try:
        commands=[];wal._db.set_trace_callback(commands.append)
        assert wal.append_after_advance(facts[0],minute)
        assert sum(sql=='COMMIT' for sql in commands)==1
        assert wal.facts(raw.symbol,minute)==facts
        assert wal._db.execute('SELECT watermark FROM state').fetchone()[0]==minute
    finally:wal.close()


def test_combined_commit_failure_restores_watermark_and_never_returns_ack(tmp_path):
    raw,minute,facts=records(1);wal=open_wal(tmp_path/'l1-minute-wal-advance-fail',raw,LossSink())
    original=wal._db
    class Broken:
        def __getattr__(self,key):return getattr(original,key)
        def execute(self,sql,*args):
            if sql=='COMMIT':raise sqlite3.OperationalError('offline fsync failure')
            return original.execute(sql,*args)
    wal._db=Broken()
    try:
        with pytest.raises(sqlite3.OperationalError):wal.append_after_advance(facts[0],minute)
        wal._db=original
        assert wal._db.execute('SELECT watermark FROM state').fetchone()[0] is None
        assert wal.facts(raw.symbol,minute)==()
    finally:wal._db=original;wal.close()


def test_transaction_local_capacity_cache_preserves_evictions_and_loss_receipts(tmp_path):
    raw,minute,facts=records(5);sink=LossSink()
    wal=open_wal(tmp_path/'l1-minute-wal-budget-cost',raw,sink,max_items=2)
    try:
        wal.advance(minute);assert all(wal.append_many(facts))
        assert wal.facts(raw.symbol,minute)==facts[-2:]
        assert sum(row.count for row in sink.rows)==3 and len(sink.applied)==3
        assert wal._db.execute('SELECT count(*) FROM facts').fetchone()[0]==2
    finally:wal.close()


def test_minute_boundary_rebatching_preserves_bar_and_reduces_commits(tmp_path):
    from realtime.tests.runtime.test_l1_closing_finalization import lane,END,DEADLINE
    from realtime.tests.runtime.test_l1_wal_minute_build import event
    results=[];commits=[]
    for mode in ('single','batch'):
        root=tmp_path/mode;root.mkdir()
        with lane(root) as (engine,state,_,sent,incidents,io):
            engine.publish_raw=False
            raws=[event(END,offset_ms=offset,seq=seq,price=price,volume=volume,amount=amount)
                for offset,seq,price,volume,amount in [(-59000,2,10,101,1010),(-58000,3,12,102,1024),(-57000,4,11,105,1055)]]
            now=END-56_000_000_000;commands=[];engine.wal._db.set_trace_callback(commands.append)
            if mode=='batch':engine.ingest_many(tuple((raw,now) for raw in raws),now)
            else:
                for raw in raws:engine.ingest(raw,now,admitted_at_ns=now)
            commits.append(sum(c=='COMMIT' for c in commands))
            source_tick(engine,DEADLINE+1)
            results.append([v for s,v in sent if s=='bars'])
    assert results[0]==results[1] and len(results[0])==1
    assert commits==[3,2]
