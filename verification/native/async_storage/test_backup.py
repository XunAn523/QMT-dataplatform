"""Cold backup/restore into a real empty PG database and fresh native files."""
import asyncio
from contextlib import asynccontextmanager
import os
from uuid import uuid4

import asyncpg
import pytest
from realtime.async_storage.backup import backup,restore,verify_backup,resume_source
from realtime.async_storage.events import EventStore
from realtime.async_storage.continuation import Continuation
from realtime.async_storage.session import SessionState
from realtime.async_storage.metadata import Conflict,Unavailable
from verification.native.async_storage.test_l1_storage import opened,DLL,PROFILE,SMALL,Owner,keys

pytestmark=pytest.mark.skipif(not os.environ.get('QMT_AS2_DSN'),reason='isolated real PostgreSQL required')


@asynccontextmanager
async def database():
    dsn=os.environ['QMT_AS2_DSN'];name='qmt_restore_'+uuid4().hex
    admin=await asyncpg.connect(dsn)
    await admin.execute('CREATE DATABASE '+name)
    try:yield dsn.rsplit('/',1)[0]+'/'+name
    finally:
        await admin.execute('DROP DATABASE '+name+' WITH (FORCE)')
        await admin.close()


async def prepared(tmp_path):
    dep='backup_'+uuid4().hex;root=tmp_path/'original'
    async with opened(root,dep) as (store,c):
        await store.append('facts',b'exact immutable input')
        def domain():
            state=SessionState(store,c,Owner(root),'2026-12-03')
            state.put('source_cut',{'sequence':99,'decimal':'0.000000000000000000001'})
            assert state.reserve_many(keys())==(True,)*5
            state.enqueue('bar:pending',{'revision':7});state.close()
        await c.run(domain)
    archive=tmp_path/'backup'
    await backup(os.environ['QMT_AS2_DSN'],[dep],{'l1':root},archive,writers_stopped=True,max_bytes=64*1024*1024)
    return dep,root,archive


def test_cold_backup_restore_preserves_decisions_pending_and_facts(tmp_path):
    async def run():
        dep,original,archive=await prepared(tmp_path)
        with pytest.raises(Unavailable):
            async with opened(original,dep):pass
        async with database() as dsn:
            target=tmp_path/'restored'
            result=await restore(dsn,archive,{'l1':target},source_dsn=os.environ['QMT_AS2_DSN'],activate=True,max_bytes=64*1024*1024)
            assert result['activated']
            store=await EventStore.open(target,DLL,dsn,dep,PROFILE,config=SMALL);c=Continuation()
            try:
                seen=[];await store.restore('facts',seen.append)
                assert seen==[b'exact immutable input']
                def recover():
                    state=SessionState(store,c,Owner(target),'2026-12-03')
                    assert state.get('source_cut')=={'sequence':99,'decimal':'0.000000000000000000001'}
                    assert state.reserve_many(keys())==(False,)*5
                    assert state.pending()[0][1]=={'revision':7}
                    state.close()
                await c.run(recover)
            finally:await store.close()
    asyncio.run(run())


def test_active_writer_blocks_backup_before_source_fence(tmp_path):
    async def run():
        dep='backup_'+uuid4().hex
        async with opened(tmp_path/'active',dep) as (store,c):
            await store.append('facts',b'alive')
            with pytest.raises(Conflict):await backup(os.environ['QMT_AS2_DSN'],[dep],{'l1':tmp_path/'active'},
                tmp_path/'backup',writers_stopped=True)
            await store.append('facts',b'still writable')
    asyncio.run(run())


def test_corrupt_backup_is_rejected_before_creating_target(tmp_path):
    async def run():
        dep,original,archive=await prepared(tmp_path)
        manifest=verify_backup(archive)
        record=manifest['files'][0]
        p=archive/'payload'/record['root']/record['path']
        with p.open('r+b') as handle:handle.write(b'CORRUPT')
        async with database() as dsn:
            with pytest.raises(Conflict):await restore(dsn,archive,{'l1':tmp_path/'restored'})
            assert not (tmp_path/'restored').exists()
    asyncio.run(run())


def test_interrupted_restore_stays_fenced_and_cannot_start(tmp_path,monkeypatch):
    async def run():
        from realtime.async_storage import backup as module
        dep,original,archive=await prepared(tmp_path)
        def failed(*args):raise OSError('injected owned restore copy failure')
        monkeypatch.setattr(module,'copy_file',failed)
        async with database() as dsn:
            target=tmp_path/'restored'
            with pytest.raises(OSError):await restore(dsn,archive,{'l1':target})
            assert (target/'.qmt-restore-incomplete').is_file()
            with pytest.raises(Unavailable):await EventStore.open(target,DLL,dsn,dep,PROFILE,config=SMALL)
    asyncio.run(run())


def test_source_can_resume_only_before_any_target_delegation(tmp_path):
    async def run():
        dep,original,archive=await prepared(tmp_path)
        assert (await resume_source(os.environ['QMT_AS2_DSN'],archive,{'l1':original},writers_stopped=True))['resumed']
        async with opened(original,dep) as (store,c):await store.append('facts',b'new authoritative cut')
        async with database() as dsn:
            with pytest.raises(Conflict):await restore(dsn,archive,{'l1':tmp_path/'stale'},source_dsn=os.environ['QMT_AS2_DSN'],activate=True)
    asyncio.run(run())


def test_one_backup_cannot_activate_two_targets_or_resume_old_source(tmp_path):
    async def run():
        dep,original,archive=await prepared(tmp_path)
        async with database() as first:
            await restore(first,archive,{'l1':tmp_path/'first'},source_dsn=os.environ['QMT_AS2_DSN'],activate=True)
            async with database() as second:
                with pytest.raises(Conflict,match='already delegated'):
                    await restore(second,archive,{'l1':tmp_path/'second'},source_dsn=os.environ['QMT_AS2_DSN'],activate=True)
            with pytest.raises(Conflict,match='delegated'):
                await resume_source(os.environ['QMT_AS2_DSN'],archive,{'l1':original},writers_stopped=True)
    asyncio.run(run())


def test_missing_live_payload_root_rejects_backup(tmp_path):
    async def run():
        dep='backup_'+uuid4().hex
        async with opened(tmp_path/'real',dep) as (store,c):await store.append('facts',b'cannot omit live root')
        wrong=tmp_path/'wrong';wrong.mkdir()
        with pytest.raises((FileNotFoundError,Conflict)):
            await backup(os.environ['QMT_AS2_DSN'],[dep],{'l1':wrong},tmp_path/'incomplete',writers_stopped=True)
        assert not (tmp_path/'incomplete'/'manifest.json').exists()
    asyncio.run(run())


def test_multiple_deployments_restore_their_own_payload_roots(tmp_path):
    async def run():
        deps=['backup_'+uuid4().hex+':l1','backup_'+uuid4().hex+':audit-l1']
        mapping=dict(zip(deps,('l1','audit')));roots={label:tmp_path/label for label in mapping.values()}
        for dep in deps:
            async with opened(roots[mapping[dep]],dep) as (store,c):await store.append('facts',dep.encode())
        archive=tmp_path/'bundle'
        await backup(os.environ['QMT_AS2_DSN'],deps,roots,archive,writers_stopped=True,max_bytes=64*1024*1024,deployment_roots=mapping)
        async with database() as dsn:
            targets={label:tmp_path/('restored-'+label) for label in mapping.values()}
            await restore(dsn,archive,targets,source_dsn=os.environ['QMT_AS2_DSN'],activate=True,max_bytes=64*1024*1024)
            for dep in deps:
                store=await EventStore.open(targets[mapping[dep]],DLL,dsn,dep,PROFILE,config=SMALL)
                try:
                    seen=[];await store.restore('facts',seen.append)
                    assert seen==[dep.encode()]
                finally:await store.close()
    asyncio.run(run())


@pytest.mark.skipif('QMT_FIT_CH_PORT' not in os.environ,reason='isolated ClickHouse required')
def test_archive_backup_restores_snapshot_and_repairs_lost_ch_projection(tmp_path):
    async def run():
        from realtime.async_storage.archive import Archive
        from realtime.fit_archive.history import ClickHouse
        from verification.native.async_storage.test_async_archive import settings,meta,fact,CONFIG
        target=ClickHouse(**settings());dep='backup_'+uuid4().hex;root=tmp_path/'archive'
        options=dict(root=root,dll=DLL,dsn=os.environ['QMT_AS2_DSN'],deployment=dep,profile_sha256=PROFILE,config=CONFIG,target=target)
        source=await Archive.open(**options);generation=None
        try:
            m=meta();await source.start_stream(m);await source.append([fact(1,m)]);await source.seal(m,1)
            generation=await source.initialize_history();await source.drain_history()
            await source.metadata.snapshot('frozen','frozen',profile=m['profile'])
            expected=await source.page('frozen',table='fit_records')
        finally:await source.close()
        archive=tmp_path/'bundle'
        try:
            await backup(os.environ['QMT_AS2_DSN'],[dep],{'archive':root},archive,writers_stopped=True,max_bytes=64*1024*1024)
            async with database() as dsn:
                restored=tmp_path/'restored'
                await restore(dsn,archive,{'archive':restored},source_dsn=os.environ['QMT_AS2_DSN'],activate=True,max_bytes=64*1024*1024)
                target.client.command('DROP DATABASE '+generation+' SYNC')
                new=await Archive.open(**dict(options,root=restored,dsn=dsn))
                try:
                    result=await new.repair_history()
                    assert result['repaired_batches']==1 and result['publication_cut']=='unchanged'
                    assert await new.page('frozen',table='fit_records')==expected
                finally:await new.close()
        finally:
            if generation:target.client.command('DROP DATABASE IF EXISTS '+generation+' SYNC')
            target.close()
    asyncio.run(run())
