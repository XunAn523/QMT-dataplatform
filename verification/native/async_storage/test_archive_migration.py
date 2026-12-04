import asyncio
import os
from uuid import uuid4
import pytest
from realtime.async_storage.archive import Archive
from realtime.async_storage.metadata import Backpressure
from realtime.fit_archive.records import ArchiveError,canonical
from realtime.fit_archive.history import ClickHouse,History
from verification.native.sqlite_oracle.local import LocalArchive
from verification.native.async_storage.migrate_archive import migrate_archive,inventory
from verification.native.async_storage.test_async_archive import DLL,PROFILE,CONFIG,settings,meta,fact

pytestmark=pytest.mark.skipif('QMT_AS2_DSN' not in os.environ or 'QMT_FIT_CH_PORT' not in os.environ,
                            reason='isolated PostgreSQL and ClickHouse required')


def prepared(tmp_path):
    owner=tmp_path/'realtime-split';owner.mkdir(mode=0o700)
    local=LocalArchive(owner/'legacy',reserve_bytes=0);target=ClickHouse(**settings());history=History(local,target)
    m=meta();first=local.append([fact(1,m)]);local.archive_pending();generation=history.initialize();history.ingest(first)
    snap=history.snapshot(profile=PROFILE)
    second=local.append([fact(2,m)]);local.seal(m['run'],m['shard'],2);local.archive_pending();history.ingest(second)
    config=dict(root=tmp_path/'new',dll=DLL,dsn=os.environ['QMT_AS2_DSN'],deployment='as5_'+uuid4().hex,profile_sha256=PROFILE,config=CONFIG)
    return owner,local,target,history,m,generation,snap,config


def test_archive_migration_preserves_generation_publication_and_query_cut(tmp_path):
    async def run():
        owner,old,target,history,m,generation,snap,config=prepared(tmp_path)
        try:
            before=inventory(old.root,128*1024*1024);expected=history.page(snap['snapshot'],table='fit_records',limit=10)
            report=await migrate_archive(config,source_root=old.root,owner_root=owner,target=target,writers_stopped=True)
            assert report['snapshots']==1 and inventory(old.root,128*1024*1024)==before
            new=await Archive.open(**config,target=target)
            try:
                assert await new.metadata.active_generation()==generation
                assert await new.page(snap['snapshot'],table='fit_records',limit=10)==expected
                current=await new.metadata.snapshot('new-snapshot','new-snapshot',profile=PROFILE)
                assert current.value['coverage'][0]['queryable_prefix']==2
                assert len((await new.page('new-snapshot',table='fit_records',limit=10))['rows'])==2
            finally:await new.close()
            assert (await migrate_archive(config,source_root=old.root,owner_root=owner,target=target,writers_stopped=True))==report
            new=await Archive.open(**config,target=target)
            try:
                # A completed conversion cannot roll back a later query cut.
                assert (await new.metadata.snapshot_page('new-snapshot'))['snapshot']['publication']>=1
            finally:await new.close()
            assert not list(config['root'].rglob('*.sqlite*'))
        finally:target.client.command('DROP DATABASE IF EXISTS '+generation+' SYNC');target.close()
    asyncio.run(run())


def test_archive_migration_interruption_blocks_start_and_resumes(tmp_path):
    async def run():
        owner,old,target,history,m,generation,snap,config=prepared(tmp_path)
        try:
            async def fault(phase):raise RuntimeError('injected conversion interruption')
            with pytest.raises(RuntimeError):await migrate_archive(config,source_root=old.root,owner_root=owner,target=target,writers_stopped=True,fault=fault)
            with pytest.raises(ArchiveError,match='migration'):await Archive.open(**config,target=target)
            report=await migrate_archive(config,source_root=old.root,owner_root=owner,target=target,writers_stopped=True)
            assert report['status']=='PASS_SYNTHETIC_OR_SUPPLIED_SOURCE'
        finally:target.client.command('DROP DATABASE IF EXISTS '+generation+' SYNC');target.close()
    asyncio.run(run())


def test_archive_input_quota_rejects_before_new_root(tmp_path):
    async def run():
        owner,old,target,history,m,generation,snap,config=prepared(tmp_path)
        try:
            with pytest.raises(Backpressure):await migrate_archive(config,source_root=old.root,owner_root=owner,target=target,
                writers_stopped=True,max_bytes=1)
            assert not config['root'].exists()
        finally:target.client.command('DROP DATABASE IF EXISTS '+generation+' SYNC');target.close()
    asyncio.run(run())


def test_expired_ranges_remain_expired_without_fabricating_payloads(tmp_path):
    async def run():
        owner,old,target,history,m,generation,snap,config=prepared(tmp_path)
        try:
            history.release(snap['snapshot'])
            first=old.batches()[0]
            with old.connection(write=True) as db:db.execute('UPDATE batches SET expired=1 WHERE id=?',(first['id'],))
            old._journal_path(first['id']).unlink()
            snap=history.snapshot(profile=PROFILE)
            expected=history.page(snap['snapshot'],table='fit_records',limit=10)
            await migrate_archive(config,source_root=old.root,owner_root=owner,target=target,writers_stopped=True)
            new=await Archive.open(**config,target=target)
            try:
                batch=await new.metadata.batch(first['id'])
                assert batch['retired'] is True and batch['object_reference'] is None
                assert (await new.metadata.receipt_view(batch['receipt_id']))['released'] is True
                assert await new.page(snap['snapshot'],table='fit_records',limit=10)==expected
            finally:await new.close()
        finally:target.client.command('DROP DATABASE IF EXISTS '+generation+' SYNC');target.close()
    asyncio.run(run())


def test_active_archive_writer_excludes_converter_but_history_can_open(tmp_path):
    async def run():
        owner,old,target,history,m,generation,snap,config=prepared(tmp_path)
        active=await Archive.open(**config,target=target)
        try:
            from realtime.async_storage.metadata import Conflict
            with pytest.raises(Conflict):await migrate_archive(config,source_root=old.root,owner_root=owner,target=target,writers_stopped=True)
            reader=await Archive.open(**config,target=target,read_only=True)
            try:
                with pytest.raises(ArchiveError):await reader.start_stream(m)
            finally:await reader.close()
        finally:
            await active.close();target.client.command('DROP DATABASE IF EXISTS '+generation+' SYNC');target.close()
    asyncio.run(run())
