import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from hashlib import sha256
import json
import os
from pathlib import Path
import time
from uuid import uuid4

import pytest
from realtime.async_storage.archive import Archive,legacy_batch
from realtime.async_storage.native import Configuration
from realtime.async_storage.process import ProcessArchive
from realtime.async_storage.metadata import Backpressure,Conflict
from realtime.async_storage import files
from realtime.fit_archive.history import ClickHouse,table_rows,History
from verification.native.sqlite_oracle.local import LocalArchive
from realtime.fit_archive.records import canonical,IntegrityError,ArchiveError,stream
from verification.native.p4.test_archive import fact

ROOT=Path(__file__).resolve().parents[3]
DLL=ROOT/'build/native-storage-windows-release/Release/qmt-storage.dll'
PROFILE=sha256(b'AS3 mock profile').hexdigest()
CONFIG=Configuration(max_payload=1024*1024,segment_bytes=2*1024*1024,pool_bytes=4*1024*1024,
                     queue_bytes=2*1024*1024,queue_items=64,control_reserve=4,max_log_bytes=8*1024*1024)
pytestmark=pytest.mark.skipif('QMT_AS2_DSN' not in os.environ or 'QMT_FIT_CH_PORT' not in os.environ,
                            reason='isolated real PostgreSQL and ClickHouse required')


def settings():
    return dict(host='127.0.0.1',port=int(os.environ['QMT_FIT_CH_PORT']),username=os.environ['QMT_FIT_CH_USER'],
                password=os.environ['QMT_FIT_CH_PASSWORD'],timeout=5)


@asynccontextmanager
async def service(root):
    target=ClickHouse(**settings())
    archive=await Archive.open(root,DLL,os.environ['QMT_AS2_DSN'],'as3_'+uuid4().hex,PROFILE,target=target,config=CONFIG)
    try:
        yield archive
    finally:
        if archive.generation:
            target.client.command('DROP DATABASE IF EXISTS '+archive.generation+' SYNC')
        await archive.close();target.close()


def meta():return stream(uuid4().hex,'0','2026-12-03',PROFILE,'test-engine')


def test_real_journal_parquet_ch_exact_reference(tmp_path):
    async def run():
        async with service(tmp_path/'native') as a:
            m=meta();await a.start_stream(m);await a.initialize_history()
            rows=[fact(i,m,output=i%3!=0) for i in range(1,9)]
            old=LocalArchive(tmp_path/'oracle');old_id=old.append(rows)
            bid=await a.append(rows);assert bid==old_id
            batch=await a.metadata.batch(bid)
            assert canonical(await a.read_native(batch))==canonical(old.read_local(old.batches()[0]))
            await a.seal(m,8);await a.drain_history()
            batch=await a.metadata.batch(bid)
            assert canonical(await a.read_parquet(batch))==canonical(rows)
            old.archive_pending()
            assert table_rows(legacy_batch(batch),rows)==table_rows(old.batches()[0],old.read_parquet(old.batches()[0]))
            snap=await a.metadata.snapshot('snapshot','snapshot',profile=PROFILE)
            assert snap.value['coverage'][0]['queryable_prefix']==8
            assert snap.value['coverage'][0]['generated']==8
            for table in ('fit_records','book_outputs','input_controls'):
                out=[];cursor=None
                while True:
                    page=await a.page('snapshot',table=table,limit=2,after=cursor)
                    out+=page['rows'];cursor=page['after']
                    if cursor is None:break
                wanted=table_rows(legacy_batch(batch),rows)[table]
                assert out==[json.loads(r[-1]) for r in wanted]
            assert not list((tmp_path/'native').rglob('*.sqlite*'))
    asyncio.run(run())


def test_overlap_retry_matches_old_archive(tmp_path):
    async def run():
        async with service(tmp_path/'archive') as a:
            m=meta();await a.start_stream(m)
            one,two,three=(fact(i,m) for i in (1,2,3))
            first=await a.append([one,two])
            assert await a.append([two])==first
            second=await a.append([two,three])
            assert (await a.metadata.batch(second))['first_seq']==3
            with pytest.raises(IntegrityError):await a.append([fact(2,m,output=False)])
            await a.seal(m,3)
    asyncio.run(run())


def test_caller_mutation_does_not_change_native_bytes(tmp_path):
    async def run():
        async with service(tmp_path/'archive') as a:
            m=meta();await a.start_stream(m);row=fact(1,m);expected=canonical([row])
            pending=asyncio.create_task(a.append([row]))
            await asyncio.sleep(0)  # admission took its immutable byte copy
            row['body']['origin_id']='caller-overwrote-data'
            bid=await pending
            assert canonical(await a.read_native(await a.metadata.batch(bid)))==expected
            await a.seal(m,1)
    asyncio.run(run())


def test_file_corruption_is_not_equal_count_success(tmp_path):
    async def run():
        async with service(tmp_path/'archive') as a:
            m=meta();await a.start_stream(m);await a.initialize_history()
            bid=await a.append([fact(1,m)]);await a.seal(m,1);await a.drain_history()
            batch=await a.metadata.batch(bid)
            path=files.safe_path(a.root,batch['object_reference']['path'])
            content=bytearray(path.read_bytes());content[len(content)//2]^=1;path.write_bytes(content)
            with pytest.raises(IntegrityError):await a.read_parquet(batch)
    asyncio.run(run())


def test_restart_reads_history_but_does_not_restore_live_book(tmp_path):
    async def run():
        root=tmp_path/'archive';dep='restart_'+uuid4().hex;target=ClickHouse(**settings());m=meta()
        first=await Archive.open(root,DLL,os.environ['QMT_AS2_DSN'],dep,PROFILE,target=target,config=CONFIG)
        await first.start_stream(m);bid=await first.append([fact(1,m)]);await first.seal(m,1)
        await first.initialize_history();await first.drain_history();generation=first.generation
        await first.close()
        second=await Archive.open(root,DLL,os.environ['QMT_AS2_DSN'],dep,PROFILE,target=target,config=CONFIG)
        try:
            assert not second.writers and not hasattr(second,'book')
            assert await second.initialize_history()==generation
            await second.metadata.snapshot('snap','snap',profile=PROFILE)
            assert len((await second.page('snap',table='fit_records'))['rows'])==1
            assert (await second.metadata.batch(bid))['row_count']==1
        finally:
            await second.close();target.client.command('DROP DATABASE '+generation+' SYNC');target.close()
    asyncio.run(run())


def test_process_100_records_credit_and_drain(tmp_path):
    p=ProcessArchive(tmp_path/'process',dll=DLL,dsn=os.environ['QMT_AS2_DSN'],deployment='process_'+uuid4().hex,
                     profile=PROFILE,clickhouse=settings(),native=CONFIG)
    try:
        m=meta();w=p.writer(m);futures=[]
        for i in range(1,101):
            ticket=w.reserve([{'op':'mock'}])
            futures.append(w.submit(ticket,[fact(i,m)]))
        for future in futures:future.result(timeout=15)
        w.close(timeout=8)
        assert w.health()['generated']==w.health()['local_durable']==100
        assert p.health()['queued_bytes']==p.health()['queued_items']==0
        p.close(timeout=30)
        assert p.last['metrics']['journal_rows']==100
        assert p.last['metrics']['queryable_groups']==p.last['metrics']['journal_groups']
        assert not list(p.root.rglob('*.sqlite*'))
    finally:
        if not p.closed:p.abort()


def test_admission_exhaustion_prevents_domain_invocation(tmp_path):
    p=ProcessArchive(tmp_path/'process',dll=DLL,dsn=os.environ['QMT_AS2_DSN'],deployment='credit_'+uuid4().hex,
                     profile=PROFILE,clickhouse=settings(),native=CONFIG)
    try:
        w=p.writer(meta());ticket=w.reserve([{'op':'ingest'}]);calls=[]
        with pytest.raises(Backpressure):
            second=w.reserve([{'op':'ingest'}])
            calls.append('fit')
        assert not calls and p.health()['queued_bytes']==ticket.bytes
        p.cancel(ticket)
        ticket=w.reserve([{'op':'ingest'}]);w.submit(ticket,[fact(1,w.meta)]).result(timeout=10)
        w.close();p.close(timeout=30)
    finally:
        if not p.closed:p.abort()
