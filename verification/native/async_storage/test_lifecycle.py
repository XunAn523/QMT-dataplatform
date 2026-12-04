"""Real native files and PG: rotation must never remove a live recovery root."""
import asyncio
from dataclasses import replace
import os
from uuid import uuid4

import pytest
from realtime.async_storage.events import EventStore
from realtime.async_storage.delta import DeltaView
from realtime.async_storage.metadata import Conflict,CommitUnknown,Backpressure
from realtime.async_storage.native import Configuration
from verification.native.async_storage.test_l1_storage import DLL,PROFILE
from realtime.async_storage.continuation import Continuation

pytestmark=pytest.mark.skipif(not os.environ.get('QMT_AS2_DSN'),reason='isolated real PostgreSQL required')
CONFIG=Configuration(max_payload=4096,segment_bytes=8192,pool_bytes=2*1024*1024,queue_bytes=1024*1024,
                     queue_items=16,control_reserve=4,max_log_bytes=8192,max_records=4)


async def opened(root,dep,**kw):
    return await EventStore.open(root,DLL,os.environ['QMT_AS2_DSN'],dep,PROFILE,config=CONFIG,**kw)


def test_many_rotations_recover_exact_compacted_view(tmp_path):
    async def run():
        dep='as5_'+uuid4().hex
        store=await opened(tmp_path,dep);c=Continuation()
        try:
            def domain():
                view=DeltaView(store,c,'facts',{'source':'mock'},('values',))
                for i in range(24):
                    with view.transaction():view.set('values',('symbol',),{'decimal':str(i)+'.0000000000000000001'})
                    if i%2==1:view.compact()
                return view.tables
            expected=await c.run(domain)
            assert store.journal.row['generation']>=8
            await store.journal.collect_unpinned()
            assert len(list(tmp_path.glob('data*')))<=3
        finally:await store.close()
        store=await opened(tmp_path,dep);c=Continuation()
        try:
            actual=await c.run(lambda:DeltaView(store,c,'facts',{'source':'mock'},('values',)).tables)
            assert actual==expected
        finally:await store.close()
    asyncio.run(run())


def test_live_facts_pin_closed_generation_and_duplicate_owner_rejected(tmp_path):
    async def run():
        dep='as5_'+uuid4().hex;store=await opened(tmp_path,dep)
        try:
            for i in range(5):await store.append('facts',str(i).encode())
            with pytest.raises(Conflict):await store.metadata.plan_journal_gc('l1',0)
            assert (tmp_path/'data').is_dir()
            with pytest.raises(Conflict):await opened(tmp_path,dep)
            seen=[];await store.restore('facts',seen.append)
            assert seen==[str(i).encode() for i in range(5)]
        finally:await store.close()
    asyncio.run(run())


def test_gc_delete_failure_keeps_planned_task_and_retries(tmp_path,monkeypatch):
    async def run():
        from realtime.async_storage import rotation
        dep='as5_'+uuid4().hex;store=await opened(tmp_path,dep)
        try:
            for i in range(5):await store.append('facts',str(i).encode())
            await store.compact('facts',b'current snapshot')
            original=rotation.delete_journal
            def denied(*args):raise PermissionError('injected owned file deletion failure')
            monkeypatch.setattr(rotation,'delete_journal',denied)
            with pytest.raises(PermissionError):await store.journal.collect_unpinned()
            assert (tmp_path/'data').is_dir()
            async with store.metadata.pool.acquire() as db:
                assert await db.fetchval("SELECT status FROM qmt_storage.journals WHERE deployment=$1 AND generation=0",dep)=='PLANNED'
            monkeypatch.setattr(rotation,'delete_journal',original)
            assert await store.journal.collect_unpinned()==[0]
            assert not (tmp_path/'data').exists()
            seen=[];await store.restore('facts',seen.append)
            assert seen==[b'current snapshot']
        finally:await store.close()
    asyncio.run(run())


def test_lost_snapshot_commit_reply_recovers_single_snapshot(tmp_path):
    async def run():
        dep='as5_'+uuid4().hex
        async def fault(phase,db,op):
            if phase=='after_commit' and op.startswith('event-base:'):raise ConnectionError('reply lost')
        store=await opened(tmp_path,dep,fault=fault)
        try:
            await store.append('facts',b'before')
            with pytest.raises(CommitUnknown):await store.compact('facts',b'snapshot')
        finally:await store.close()
        store=await opened(tmp_path,dep)
        try:
            seen=[];await store.restore('facts',seen.append)
            assert seen==[b'snapshot']
        finally:await store.close()
    asyncio.run(run())


def test_pinned_generation_limit_fails_without_deleting_facts(tmp_path):
    async def run():
        dep='as5_'+uuid4().hex;store=await opened(tmp_path,dep)
        try:
            for i in range(32):await store.append('facts',str(i).encode())
            with pytest.raises(Backpressure):await store.append('facts',b'over quota')
            assert len(list(tmp_path.glob('data*')))==8
        finally:await store.close()
        # The retained set is deliberately full. Recovery can still inspect
        # facts via the administrative path; live writer admission must fail.
        with pytest.raises(Backpressure):await opened(tmp_path,dep)
    asyncio.run(run())


def test_multipart_snapshot_recovery_and_tail(tmp_path):
    async def run():
        dep='as5_'+uuid4().hex;store=await opened(tmp_path,dep)
        payload=b'exact Decimal 0.0000000000000000001;'*300
        try:
            for i in range(5):await store.append('facts',str(i).encode())
            await store.compact('facts',payload)
            base=await store.metadata.event_base('facts')
            assert len(base['parts'])==3
            await store.append('facts',b'tail')
            await store.journal.collect_unpinned()
            with pytest.raises(Conflict):
                await store.metadata.plan_journal_gc('l1',base['parts'][0]['location']['directory']=='data' and 0 or 1)
        finally:await store.close()
        store=await opened(tmp_path,dep)
        try:
            seen=[];await store.restore('facts',seen.append)
            assert seen==[payload,b'tail']
        finally:await store.close()
    asyncio.run(run())


def test_snapshot_capacity_preflight_does_not_write_partial_parts(tmp_path):
    async def run():
        dep='as5_'+uuid4().hex;store=await opened(tmp_path,dep)
        try:
            for i in range(31):await store.append('facts',str(i).encode())
            count=store.journal.count
            with pytest.raises(Backpressure):await store.compact('facts',b'x'*9000)
            assert store.journal.count==count and store.failed is None
            seen=[];await store.restore('facts',seen.append)
            assert len(seen)==31
        finally:await store.close()
    asyncio.run(run())


@pytest.mark.skipif(not os.environ.get('QMT_FIT_CH_PORT'),reason='isolated real ClickHouse required')
def test_closed_archive_journal_reclaimed_only_after_parquet_handoff(tmp_path):
    async def run():
        from verification.native.async_storage.test_async_archive import service,meta,fact
        async with service(tmp_path) as archive:
            m=meta();await archive.start_stream(m)
            bid=await archive.append([fact(1,m)]);old=await archive.metadata.batch(bid)
            await archive.seal(m,1)
            assert await archive.collect_journals()==[]
            await archive.initialize_history();await archive.drain_history()
            assert len(await archive.collect_journals())==1
            # A pre-handoff caller still resolves exact data after physical GC.
            assert await archive.read_native(old)==[fact(1,m)]
            assert len(archive.stream_cursors)==0
    asyncio.run(run())


@pytest.mark.skipif(not os.environ.get('QMT_FIT_CH_PORT'),reason='isolated real ClickHouse required')
def test_empty_archive_stream_seals_and_reclaims_without_data(tmp_path):
    async def run():
        from verification.native.async_storage.test_async_archive import service,meta
        async with service(tmp_path) as archive:
            m=meta();await archive.start_stream(m);await archive.seal(m,0)
            assert len(await archive.collect_journals())==1
            await archive.initialize_history()
            snap=await archive.metadata.snapshot('empty','empty',profile=m['profile'])
            assert snap.value['coverage'][0]['generated']==0
    asyncio.run(run())


@pytest.mark.skipif(not os.environ.get('QMT_FIT_CH_PORT'),reason='isolated real ClickHouse required')
def test_pinned_early_journal_does_not_starve_later_gc_page(tmp_path):
    async def run():
        from verification.native.async_storage.test_async_archive import service,meta,fact
        async with service(tmp_path) as archive:
            await archive.initialize_history()
            a,b=dict(meta(),run='aaa'),dict(meta(),run='bbb')
            for m in (a,b):
                await archive.start_stream(m);bid=await archive.append([fact(1,m)]);await archive.seal(m,1)
            await archive.ingest(bid)
            assert await archive.collect_journals(limit=1)==[]
            assert len(await archive.collect_journals(limit=1))==1
    asyncio.run(run())


def test_unknown_file_stops_gc_without_removing_known_files(tmp_path):
    async def run():
        dep='as5_'+uuid4().hex;store=await opened(tmp_path,dep)
        try:
            for i in range(5):await store.append('facts',str(i).encode())
            await store.compact('facts',b'snapshot')
            foreign=tmp_path/'data'/'user-file.txt';foreign.write_text('preserve me')
            with pytest.raises(Conflict):
                # Call deletion directly to check quarantine, rather than the
                # collector's expected handling of still-pinned PG roots.
                from realtime.async_storage.rotation import delete_journal
                delete_journal(tmp_path,'data')
            assert foreign.read_text()=='preserve me' and (tmp_path/'data'/'checkpoint-a.bin').exists()
        finally:await store.close()
    asyncio.run(run())


@pytest.mark.skipif(not os.environ.get('QMT_FIT_CH_PORT'),reason='isolated real ClickHouse required')
def test_query_snapshot_pins_parquet_and_failed_gc_retries(tmp_path,monkeypatch):
    async def run():
        from verification.native.async_storage.test_async_archive import service,meta,fact
        from realtime.async_storage import files
        async with service(tmp_path) as archive:
            m=meta();await archive.start_stream(m);await archive.initialize_history()
            bid=await archive.append([fact(1,m)])
            await archive.seal(m,1);await archive.drain_history()
            await archive.metadata.snapshot('snapshot','snapshot',profile=m['profile'])
            async with archive.metadata.pool.acquire() as db:
                now=await db.fetchval('SELECT (extract(epoch from clock_timestamp())*1000000000)::bigint')
            options=dict(trading_day_before='2026-12-05',created_before_ns=now)
            with pytest.raises(Conflict):await archive.metadata.retire('retire',bid,**options)
            await archive.metadata.release_snapshot('release','snapshot')
            await archive.metadata.retire('retire',bid,**options)
            original=files.delete_parquet
            def denied(*args):raise PermissionError('owned delete unavailable')
            monkeypatch.setattr(files,'delete_parquet',denied)
            with pytest.raises(PermissionError):await archive.collect_objects()
            assert (await archive.metadata.object_gc_page())[0]['batch_id']==bid
            monkeypatch.setattr(files,'delete_parquet',original)
            assert await archive.collect_objects()==[bid]
            assert await archive.collect_objects()==[]
    asyncio.run(run())
