"""Synthetic stopped legacy DBs, real native Journal and PostgreSQL target."""
import asyncio
from hashlib import sha256
import os
from uuid import uuid4

import pytest
from realtime.async_storage.continuation import Continuation
from realtime.async_storage.events import EventStore
from realtime.async_storage.metadata import Conflict,Unavailable
from realtime.async_storage.session import SessionState
from realtime.split_runtime.infra import ProcessOwner
from verification.native.sqlite_oracle.infra import SessionState as OldSession
from verification.native.async_storage.migrate_legacy import migrate_l1,fingerprint
from verification.native.async_storage.test_l1_storage import DLL,PROFILE,SMALL,keys,Owner

pytestmark=pytest.mark.skipif(not os.environ.get('QMT_AS2_DSN'),reason='isolated real PostgreSQL required')
DAY='2026-12-03'


def prepared(tmp_path):
    root=tmp_path/'realtime-split';owner=ProcessOwner(root,'l1')
    try:
        state=OldSession(owner,DAY)
        state.put('revision:600900.SH:label',7)
        state.put('decimal',{'volume':'123456789.0000000000000000001'})
        state.enqueue('pending',{'revision':7,'volume':'0.0000000000000000001'})
        assert all(state.reserve_many(keys()))
        state.close()
    finally:owner.close()
    settings=dict(root=tmp_path/'new',dll=DLL,dsn=os.environ['QMT_AS2_DSN'],deployment='as5_'+uuid4().hex,profile=PROFILE,config=SMALL)
    options=dict(source_root=root,lane='l1',day=DAY,inputs=[('session',root/DAY/'l1.sqlite3')],writers_stopped=True)
    return settings,options


def test_session_migration_retains_keys_revision_decimal_and_pending(tmp_path):
    async def run():
        settings,options=prepared(tmp_path);path=options['inputs'][0][1];before=fingerprint(path)
        report=await migrate_l1(settings,**options)
        assert report['status']=='PASS_SYNTHETIC_OR_SUPPLIED_SOURCE' and fingerprint(path)==before
        store=await EventStore.open(**settings);c=Continuation()
        try:
            def check():
                state=SessionState(store,c,Owner(tmp_path),DAY)
                assert state.get('revision:600900.SH:label')==7
                assert state.get('decimal')['volume']=='123456789.0000000000000000001'
                assert state.pending()[0][1]=={'revision':7,'volume':'0.0000000000000000001'}
                assert state.reserve_many(keys())==(False,)*5
                state.acknowledge('pending',state.pending()[0][2]);state.close()
            await c.run(check)
        finally:await store.close()
        # A completed importer never resurrects a task subsequently ACKed by runtime.
        assert (await migrate_l1(settings,**options))['replayed'] is True
        store=await EventStore.open(**settings)
        try:assert await store.metadata.outbox_page('session:l1:'+DAY)==[]
        finally:await store.close()
    asyncio.run(run())


def test_interrupted_migration_blocks_startup_and_resumes_same_bundle(tmp_path):
    async def run():
        settings,options=prepared(tmp_path)
        async def fault(phase):
            if phase=='after_payload':raise RuntimeError('injected interruption')
        with pytest.raises(RuntimeError,match='injected'):await migrate_l1(settings,**options,fault=fault)
        assert (settings['root']/'.qmt-migration-incomplete').exists()
        with pytest.raises(Unavailable,match='migration'):await EventStore.open(**settings)
        report=await migrate_l1(settings,**options)
        assert report['status']=='PASS_SYNTHETIC_OR_SUPPLIED_SOURCE'
        assert not (settings['root']/'.qmt-migration-incomplete').exists()
    asyncio.run(run())


def test_live_old_lane_cannot_be_migrated(tmp_path):
    async def run():
        settings,options=prepared(tmp_path);owner=ProcessOwner(options['source_root'],'l1')
        try:
            with pytest.raises((OSError,Conflict)):await migrate_l1(settings,**options)
            assert not settings['root'].exists()
        finally:owner.close()
    asyncio.run(run())


def test_bad_legacy_checksum_rejected_before_new_storage(tmp_path):
    async def run():
        import sqlite3
        settings,options=prepared(tmp_path)
        with sqlite3.connect(options['inputs'][0][1]) as db:db.execute("UPDATE meta SET h='bad' WHERE k='decimal'")
        with pytest.raises(Conflict,match='checksum'):await migrate_l1(settings,**options)
        assert not settings['root'].exists()
    asyncio.run(run())


def test_changed_bundle_cannot_resume_partial_migration(tmp_path):
    async def run():
        settings,options=prepared(tmp_path)
        async def fault(phase):raise RuntimeError('interrupted')
        with pytest.raises(RuntimeError):await migrate_l1(settings,**options,fault=fault)
        owner=ProcessOwner(options['source_root'],'l1')
        try:
            old=OldSession(owner,DAY);old.put('another','value');old.close()
        finally:owner.close()
        with pytest.raises(Conflict,match='input differs'):await migrate_l1(settings,**options)
    asyncio.run(run())


def test_fact_commit_watermark_and_loss_states_migrate_exactly(tmp_path):
    async def run():
        from dataclasses import asdict
        from verification.native.sqlite_oracle.l1_minute_wal import L1MinuteWal as OldWal
        from verification.native.sqlite_oracle.l1_loss_spool import L1LossSpool as OldLoss
        from realtime.async_storage.wal import L1MinuteWal
        from realtime.async_storage.loss import L1LossSpool
        from realtime.intraday_quote_bars.l1_storage_contract import WalLoss
        from realtime.tests.runtime.test_l1_minute_wal import records
        settings,options=prepared(tmp_path);raw,minute,items=records(2)
        root=options['source_root'];owner=ProcessOwner(root,'l1')
        lossroot=root/'l1-exception-spool-test';walroot=root/DAY/'l1-minute-wal-test'
        common=dict(session_id=raw.source_session_id,generation=raw.source_generation,fence=owner,
            max_payload_bytes=100000,max_disk_bytes=16*1024*1024,min_free_bytes=0)
        loss=OldLoss(root=lossroot,max_records=100,**common)
        wal=OldWal(root=walroot,symbols=(raw.symbol,),loss_sink=loss,max_items=10,**common)
        try:
            wal.advance(minute);assert all(wal.append_many(items))
            _,digest=wal.snapshot(raw.symbol,minute)
            wal.confirm_committed(raw.symbol,minute,last_sequence=items[-1].sequence,input_sha256=digest,bar_sha256='a'*64)
            planned=WalLoss(raw.symbol,minute,100,101,2,'CAPACITY_REJECTED')
            applied=WalLoss(raw.symbol,minute,102,102,1,'WINDOW_EXPIRED')
            loss.record(planned);loss.record(applied);loss.mark_applied(loss.id_for(applied))
            loss.mark_synced(loss.id_for(applied),expected_state='APPLIED')
            expected_pending=loss.pending(limit=100);expected_unsynced=loss.unsynced(limit=100)
        finally:wal.close();loss.close();owner.close()
        options['inputs'] += [('loss',lossroot/'l1-exceptions.sqlite3'),('wal',walroot/'l1-minute.sqlite3')]
        before={str(p):fingerprint(p) for _,p in options['inputs']}
        await migrate_l1(settings,**options)
        assert {str(p):fingerprint(p) for _,p in options['inputs']}==before
        store=await EventStore.open(**settings);c=Continuation()
        try:
            def check():
                current=dict(common,fence=Owner(root))
                newloss=L1LossSpool(store,c,root=lossroot,max_records=100,**current)
                newwal=L1MinuteWal(store,c,root=walroot,symbols=(raw.symbol,),loss_sink=newloss,max_items=10,**current)
                assert newwal.facts(raw.symbol,minute)==items
                assert newwal.snapshot(raw.symbol,minute)[1]==digest
                assert newloss.pending(limit=100)==expected_pending
                assert newloss.unsynced(limit=100)==expected_unsynced
                assert newwal.tables['commits'][(raw.symbol,minute)]==[items[-1].sequence,digest,'a'*64]
            await c.run(check)
        finally:await store.close()
    asyncio.run(run())


def test_audit_review_tombstone_pending_delivery_and_budget_survive_migration(tmp_path):
    async def run():
        import sqlite3
        from verification.native.sqlite_oracle.storage import ExceptionLog
        from verification.native.sqlite_oracle.slow_audit_budget import reserve_once
        from realtime.async_storage.audit import AuditLog,DeliveryJournal
        root=tmp_path/'realtime-split';owner=ProcessOwner(root,'l2')
        try:
            old=ExceptionLog(owner)
            kept=old.record(DAY,'KEPT',details={'number':'0.0000000000000000001'})
            removed=old.record(DAY,'REMOVED');old.review(removed['incident_id'],'operator');old.clear_reviewed(removed['incident_id'])
            old.db.execute('CREATE TABLE delivery_tasks(k TEXT,h TEXT,v BLOB,at_ns INTEGER,PRIMARY KEY(k,h))')
            old.db.execute('CREATE TABLE delivery_meta(k TEXT PRIMARY KEY,v BLOB)')
            body=b'{"pending":"exact"}'
            old.db.execute('INSERT INTO delivery_tasks VALUES(?,?,?,?)',('z-old',sha256(body).hexdigest(),body,123))
            old.db.execute('INSERT INTO delivery_tasks VALUES(?,?,?,?)',('a-new',sha256(b'new').hexdigest(),b'new',124))
            old.db.execute('INSERT INTO delivery_meta VALUES(?,?)',('failure_history',b'{"revision":7}'))
            path=old.path;old.close()
            assert reserve_once(root,DAY,4,'a'*32,max_bytes=4,max_records=1)
        finally:owner.close()
        settings=dict(root=tmp_path/'new',dll=DLL,dsn=os.environ['QMT_AS2_DSN'],deployment='as5_'+uuid4().hex,profile=PROFILE,config=SMALL)
        options=dict(source_root=root,lane='l2',day=DAY,inputs=[('audit',path),('budget',root/('l2-audit-budget-'+DAY+'.sqlite3'))],writers_stopped=True)
        await migrate_l1(settings,**options)
        store=await EventStore.open(**settings);c=Continuation()
        try:
            def check():
                log=AuditLog(store,c,'audit:l2',lane='l2');journal=DeliveryJournal(log,10,4096)
                assert log.get(kept['incident_id'])==kept
                assert log.is_cleared(removed['incident_id']) and log.get(removed['incident_id']) is None
                assert journal.pending()==[('z-old',body),('a-new',b'new')] and journal.history()=={'revision':7}
                assert log.reserve_once(DAY,4,'a'*32,max_bytes=4,max_records=1)
                assert not log.reserve_once(DAY,1,'b'*32,max_bytes=4,max_records=1)
                assert any(key[1]=='CLEAR' for key in log.tables['reviews'])
            await c.run(check)
        finally:await store.close()
        assert (await migrate_l1(settings,**options))['replayed']
    asyncio.run(run())
