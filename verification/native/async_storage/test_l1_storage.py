import asyncio
from contextlib import asynccontextmanager,contextmanager
from dataclasses import replace
from hashlib import sha256
import json
import os
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest

from realtime.async_storage.continuation import Continuation
from realtime.async_storage.events import EventStore
from realtime.async_storage.native import Configuration
from realtime.async_storage.session import SessionState
from realtime.async_storage.wal import L1MinuteWal
from realtime.async_storage.loss import L1LossSpool
from realtime.async_storage.metadata import CommitUnknown,Conflict
from realtime.intraday_quote_bars.l1_storage_contract import MinuteWalError,MinuteWalBatchError
from realtime.tests.runtime.test_l1_minute_wal import records,LossSink
from realtime.split_runtime.protocol import timestamp

ROOT=Path(__file__).resolve().parents[3]
DLL=ROOT/'build/native-storage-windows-release/Release/qmt-storage.dll'
DSN=os.environ.get('QMT_AS2_DSN')
PROFILE=sha256(b'AS4 current host mock').hexdigest()
SMALL=Configuration(max_payload=2*1024*1024,segment_bytes=4*1024*1024,pool_bytes=8*1024*1024,
    queue_bytes=4*1024*1024,queue_items=64,control_reserve=4,max_log_bytes=16*1024*1024)
pytestmark=pytest.mark.skipif(not DSN,reason='isolated real PostgreSQL required')


class Owner:
    lane='l1'
    def __init__(self,root):self.root=root
    def guard(self):pass
    @contextmanager
    def hold(self):yield


@asynccontextmanager
async def opened(root,deployment=None,**kwargs):
    store=await EventStore.open(root,DLL,DSN,deployment or 'as4_'+uuid4().hex,PROFILE,config=SMALL,**kwargs)
    try:yield store,Continuation()
    finally:await store.close()


def keys():
    return tuple(dict(trading_date='2026-12-03',symbol='600900.SH',period=p,label_ns=timestamp('2026-12-03',14))
        for p in ('1m','5m','15m','30m','60m'))


def new_wal(store,c,root,raw,sink,capacity=10):
    return L1MinuteWal(store,c,root=root,session_id=raw.source_session_id,generation=raw.source_generation,
        symbols=(raw.symbol,),fence=Owner(root),loss_sink=sink,max_items=capacity,max_payload_bytes=100000,
        max_disk_bytes=16*1024*1024,min_free_bytes=0)


def test_continuation_yields_same_owner_and_cancels_stack(tmp_path):
    async def run():
        c=Continuation();observed=[];entered=asyncio.Event();release=asyncio.Event()
        def domain():
            observed.append('before')
            try:
                c.wait(waiting(),'WAIT_FACTS_DURABLE')
            finally:observed.append('unwound')
        async def waiting():entered.set();await release.wait()
        task=asyncio.create_task(c.run(domain));await entered.wait()
        assert c.phase=='WAIT_FACTS_DURABLE' and observed==['before']
        with pytest.raises(RuntimeError):await c.run(lambda:None)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):await task
        assert observed==['before','unwound'] and c.phase=='IDLE'
        assert await c.run(lambda:123)==123
    asyncio.run(run())


def test_event_recovery_exact_bytes_and_identity(tmp_path):
    async def run():
        deployment='as4_'+uuid4().hex;payload=b'\x00\xff123'
        async with opened(tmp_path/'data',deployment) as (s,c):
            receipt=await s.append('facts',payload)
            assert receipt.payload_sha256==sha256(payload).hexdigest()
        async with opened(tmp_path/'data',deployment) as (s,c):
            result=[];await s.restore('facts',result.append)
            assert result==[payload]
            with pytest.raises(Conflict):
                await s.metadata.append_event('wrong','facts',2,'0'*64,receipt.receipt_id)
    asyncio.run(run())


def test_pg_wait_suspends_domain_without_blocking_event_loop(tmp_path):
    async def run():
        async with opened(tmp_path/'data') as (s,c):
            state=await c.run(SessionState,s,c,Owner(tmp_path),'2026-12-03')
            db=await asyncpg.connect(DSN);tx=db.transaction();await tx.start()
            await db.execute('SELECT * FROM qmt_storage.deployments WHERE deployment=$1 FOR UPDATE',s.metadata.deployment)
            entered=asyncio.Event();task=None
            def domain():entered.set();state.put('cursor',123);return 'durable'
            try:
                task=asyncio.create_task(c.run(domain));await entered.wait()
                for _ in range(12):await asyncio.sleep(.01)
                assert not task.done() and c.phase=='WAIT_SESSION_COMMIT'
                await tx.rollback()
                assert await task=='durable'
            finally:
                await db.close()
                if task and not task.done():task.cancel();await asyncio.gather(task,return_exceptions=True)
            await c.run(state.close)
    asyncio.run(run())


def test_state_barrier_and_reservation_survive_later_rollback(tmp_path):
    async def run():
        dep='as4_'+uuid4().hex
        async with opened(tmp_path/'data',dep) as (s,c):
            def domain():
                state=SessionState(s,c,Owner(tmp_path),'2026-12-03')
                with pytest.raises(RuntimeError,match='after send'):
                    with state.batch_updates():
                        state.put('before',{'decimal':'0.100000000000000000001','null':None})
                        assert state.reserve_many(keys())==(True,)*5
                        state.put('after',2)
                        raise RuntimeError('after send')
                assert state.get('after') is None
                state.close()
            await c.run(domain)
        async with opened(tmp_path/'data',dep) as (s,c):
            def recovered():
                state=SessionState(s,c,Owner(tmp_path),'2026-12-03')
                assert state.get('before')['decimal']=='0.100000000000000000001'
                assert state.get('after') is None and state.reserve_many(keys())==(False,)*5
                state.close()
            await c.run(recovered)
    asyncio.run(run())


def test_lost_reservation_reply_never_grants_retry_send(tmp_path):
    async def run():
        dep='as4_'+uuid4().hex
        async def fault(point,db,op):
            if point=='after_commit' and op.startswith('reserve:'):raise ConnectionError('lost reply')
        async with opened(tmp_path/'data',dep,fault=fault) as (s,c):
            def first():
                state=SessionState(s,c,Owner(tmp_path),'2026-12-03')
                with pytest.raises(CommitUnknown):state.reserve_many(keys())
                state.close()
            await c.run(first)
        async with opened(tmp_path/'data',dep) as (s,c):
            def second():
                state=SessionState(s,c,Owner(tmp_path),'2026-12-03')
                assert state.reserve_many(keys())==(False,)*5
                state.close()
            await c.run(second)
    asyncio.run(run())


def test_outbox_old_ack_restart_and_new_revision(tmp_path):
    async def run():
        dep='as4_'+uuid4().hex
        async with opened(tmp_path/'data',dep) as (s,c):
            def first():
                state=SessionState(s,c,Owner(tmp_path),'2026-12-03')
                state.enqueue('bar',dict(revision=1,price='1.0000000000000000001'))
                old=state.pending()[0][2]
                state.enqueue('bar',dict(revision=2,price='1.0000000000000000002'))
                state.acknowledge('bar',old)
                assert state.pending()[0][1]['revision']==2
                state.close()
            await c.run(first)
        async with opened(tmp_path/'data',dep) as (s,c):
            def second():
                state=SessionState(s,c,Owner(tmp_path),'2026-12-03')
                row=state.pending()[0];assert row[1]['price']=='1.0000000000000000002'
                state.acknowledge(row[0],row[2]);assert state.pending()==[]
                state.enqueue('bar',dict(revision=3))
                assert state.pending()[0][1]==dict(revision=3)
                state.close()
            await c.run(second)
    asyncio.run(run())


def test_session_state_and_outbox_rollback_atomically(tmp_path):
    async def run():
        dep='as4_'+uuid4().hex;armed=False
        async def fault(point,db,op):
            if armed and point=='before_commit' and op.startswith('session:'):raise RuntimeError('injected rollback')
        async with opened(tmp_path/'data',dep,fault=fault) as (s,c):
            state=await c.run(SessionState,s,c,Owner(tmp_path),'2026-12-03');armed=True
            def fail():
                with pytest.raises(RuntimeError,match='injected rollback'):
                    with state.batch_updates():state.put('cursor',20);state.enqueue('bar',dict(revision=1))
                state.close()
            await c.run(fail)
        async with opened(tmp_path/'data',dep) as (s,c):
            def recover():
                state=SessionState(s,c,Owner(tmp_path),'2026-12-03')
                assert state.get('cursor') is None and state.pending()==[]
                state.close()
            await c.run(recover)
    asyncio.run(run())


def test_fact_window_restart_confirm_and_expiry(tmp_path):
    async def run():
        raw,minute,items=records(3);dep='as4_'+uuid4().hex;sink=LossSink();root=tmp_path/'l1-minute-wal-test'
        async with opened(tmp_path/'data',dep) as (s,c):
            def first():
                wal=new_wal(s,c,root,raw,sink);wal.advance(minute)
                assert wal.append_many(items)==(True,)*3
                assert wal.append(items[0]) is False
                rows,digest=wal.snapshot(raw.symbol,minute);assert rows==items
                wal.confirm_committed(raw.symbol,minute,last_sequence=items[-1].sequence,input_sha256=digest,bar_sha256='a'*64)
                wal.close()
            await c.run(first)
        async with opened(tmp_path/'data',dep) as (s,c):
            def second():
                wal=new_wal(s,c,root,raw,sink);assert wal.facts(raw.symbol,minute)==items
                wal.advance(minute+2);assert wal.facts(raw.symbol,minute)==() and sink.rows==[]
                wal.close()
            await c.run(second)
    asyncio.run(run())


def test_capacity_and_loss_failure_preserve_original_prefix(tmp_path):
    async def run():
        raw,minute,items=records(3);sink=LossSink()
        async with opened(tmp_path/'data') as (s,c):
            def domain():
                wal=new_wal(s,c,tmp_path/'l1-minute-wal-test',raw,sink,2)
                wal.advance(minute);assert wal.append_many(items[:2])==(True,True)
                sink.fail=True
                with pytest.raises(MinuteWalError):wal.append(items[2])
                assert wal.facts(raw.symbol,minute)==items[:2]
                sink.fail=False;assert wal.append(items[2])
                assert wal.facts(raw.symbol,minute)==items[1:]
                assert sink.rows[-1].reason=='CAPACITY_EVICTION'
                wal.close()
            await c.run(domain)
    asyncio.run(run())


def test_native_wal_batch_returns_only_durable_good_prefix(tmp_path):
    async def run():
        raw,minute,items=records(2);sink=LossSink()
        async with opened(tmp_path/'data') as (s,c):
            def domain():
                wal=new_wal(s,c,tmp_path/'l1-minute-wal-test',raw,sink);wal.advance(minute)
                bad=replace(items[1],generation=items[1].generation+1)
                with pytest.raises(MinuteWalBatchError) as error:wal.append_many((items[0],bad))
                assert error.value.committed_prefix==(True,)
                assert wal.facts(raw.symbol,minute)==items[:1]
                wal.close()
            await c.run(domain)
    asyncio.run(run())


def test_real_loss_planned_applied_sync_and_restart(tmp_path):
    async def run():
        raw,minute,items=records(1);dep='as4_'+uuid4().hex;root=tmp_path/'l1-exception-spool-test'
        def loss(s,c):return L1LossSpool(s,c,root=root,session_id=raw.source_session_id,generation=raw.source_generation,
            fence=Owner(tmp_path),max_records=100,max_payload_bytes=100000,max_disk_bytes=8*1024*1024,min_free_bytes=0)
        async with opened(tmp_path/'data',dep) as (s,c):
            def first():
                spool=loss(s,c);wal=new_wal(s,c,tmp_path/'l1-minute-wal-test',raw,spool)
                wal.append_after_advance(items[0],minute);wal.advance(minute+2)
                row=spool.unsynced(limit=10)[0];assert row.state=='APPLIED'
                assert spool.mark_synced(row.incident_id,expected_state='PLANNED') is False
                assert spool.mark_synced(row.incident_id,expected_state='APPLIED') is True
                assert spool.unsynced(limit=10)==()
                wal.close();spool.close()
            await c.run(first)
        async with opened(tmp_path/'data',dep) as (s,c):
            def second():
                spool=loss(s,c);assert spool.unsynced(limit=10)==() and len(spool.pending(limit=10))==1
                spool.close()
            await c.run(second)
    asyncio.run(run())
