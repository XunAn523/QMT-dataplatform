"""L1 lifecycle recovery using native facts and actual PostgreSQL metadata."""
import asyncio
from uuid import uuid4
import os

import pytest
from realtime.async_storage.l1_worker import Ports,DurableReset
from realtime.async_storage.session import SessionState
from realtime.async_storage.loss import L1LossSpool
from realtime.intraday_quote_bars.l1_storage_contract import WalLoss
from realtime.split_runtime.protocol import timestamp
from verification.native.async_storage.test_l1_storage import opened,new_wal,Owner,records

pytestmark=pytest.mark.skipif(not os.environ.get('QMT_AS2_DSN'),reason='isolated real PostgreSQL required')


def test_reset_receipt_restart_and_next_day(monkeypatch,tmp_path):
    monkeypatch.setenv('DATA_PLATFORM_PREOPEN_RESET','0850-v1')
    async def run():
        dep='as4_reset_'+uuid4().hex;calls=[]
        async with opened(tmp_path/'data',dep) as (s,c):
            def first():
                reset=DurableReset(Ports(s,c),'l1-worker')
                assert reset.run(timestamp('2026-12-03',8,51),lambda cut:calls.append(cut))
                assert reset.status['phase']=='DONE'
            await c.run(first)
        async with opened(tmp_path/'data',dep) as (s,c):
            def recover():
                reset=DurableReset(Ports(s,c),'l1-worker')
                assert not reset.run(timestamp('2026-12-03',8,52),lambda cut:calls.append(cut))
                assert reset.status['phase']=='DONE' and reset.status['cold_start']
                assert reset.run(timestamp('2026-12-04',8,51),lambda cut:calls.append(cut))
                assert len(calls)==2
            await c.run(recover)
        assert not list(tmp_path.rglob('*.sqlite*'))
    asyncio.run(run())


def test_interrupted_reset_does_not_repeat_mutation(monkeypatch,tmp_path):
    monkeypatch.setenv('DATA_PLATFORM_PREOPEN_RESET','0850-v1')
    async def run():
        dep='as4_reset_'+uuid4().hex
        async with opened(tmp_path/'data',dep) as (s,c):
            def interrupted():
                reset=DurableReset(Ports(s,c),'l1-worker');reset.cutoff(timestamp('2026-12-03',8,51))
                reset.status['phase']='STARTED';reset._write()
            await c.run(interrupted)
        async with opened(tmp_path/'data',dep) as (s,c):
            def recover():
                reset=DurableReset(Ports(s,c),'l1-worker');calls=[]
                assert not reset.run(timestamp('2026-12-03',8,52),lambda cut:calls.append(cut))
                assert reset.status['phase']=='FAILED' and reset.status['error_type']=='InterruptedReset'
                assert calls==[]
            await c.run(recover)
    asyncio.run(run())


def test_joined_cleanup_retains_loss_and_clears_session_facts(tmp_path):
    async def run():
        dep='as4_cleanup_'+uuid4().hex;owner=Owner(tmp_path/'realtime-split');day='2026-12-03'
        raw,minute,facts=records(1);wal_root=owner.root/day/'l1-minute-wal-test'
        def loss(s,c):return L1LossSpool(s,c,root=owner.root/'l1-exception-spool-test',
            session_id=raw.source_session_id,generation=raw.source_generation,fence=owner,
            max_records=100,max_payload_bytes=100000,max_disk_bytes=8*1024*1024,min_free_bytes=0)
        async with opened(tmp_path/'data',dep) as (s,c):
            def cleanup():
                ports=Ports(s,c);state=SessionState(s,c,owner,day);spool=loss(s,c)
                wal=new_wal(s,c,wal_root,raw,spool);wal.append_after_advance(facts[0],minute)
                spool.record(WalLoss(raw.symbol,minute,1,1,1,'CAPACITY_REJECTED'))
                state.enqueue('bar:pending',dict(bar=dict(symbol=raw.symbol)))
                joined=[];incidents=[]
                class IO:
                    def close(self):joined.append('io')
                def close_wal():
                    assert joined==['io'];wal.close();joined.append('wal')
                options=dict(owner=owner,state=state,io=IO(),wals=[wal_root],close_wal=close_wal,
                    incident=lambda *args:incidents.append(args))
                with pytest.raises(ValueError):ports.clean_session(now_ns=timestamp(day,15,39),**options)
                assert not joined
                assert ports.clean_session(now_ns=timestamp(day,15,40),**options)
                assert joined==['io','wal'] and state.get('cleaned') is True and not state.pending()
                assert incidents[0][0]=='DAY_END_UNCONFIRMED_WRITE'
                state.close();spool.close()
            await c.run(cleanup)
        async with opened(tmp_path/'data',dep) as (s,c):
            def recover():
                state=SessionState(s,c,owner,day);spool=loss(s,c);wal=new_wal(s,c,wal_root,raw,spool)
                assert state.get('cleaned') is True and not state.pending()
                assert wal.facts(raw.symbol,minute)==()
                assert len(spool.unsynced(limit=10))==1
                state.close();wal.close();spool.close()
            await c.run(recover)
    asyncio.run(run())
