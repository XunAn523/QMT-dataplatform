"""Audit business behavior against the old oracle and actual new persistence."""
import asyncio
import os
from pathlib import Path
from uuid import uuid4

import pytest
from realtime.async_storage.audit import AuditLog,DeliveryJournal
from realtime.async_storage.metadata import Backpressure,Conflict
from verification.native.async_storage.test_l1_storage import opened,Owner

pytestmark=pytest.mark.skipif(not os.environ.get('QMT_AS2_DSN'),reason='isolated real PostgreSQL required')


def aggregate(n):
    return dict(day='2026-12-04',symbol='600900.SH',code='MOCK_FAILURE',aggregate=dict(
        first_at_utc_ns=100,last_at_utc_ns=100+n,first_details={'source':'mock'},last_details={},occurrences=n))


def test_exact_aggregate_review_and_ack_boundary_against_oracle(tmp_path,monkeypatch):
    from verification.native.sqlite_oracle.storage import ExceptionLog
    import time
    monkeypatch.setattr(time,'time_ns',lambda:1796346000000000000)
    root=tmp_path/'oracle';root.mkdir()
    old=ExceptionLog(Owner(root),aggregate=True)
    async def run():
        async with opened(tmp_path/'new') as (store,c):
            def domain():
                new=AuditLog(store,c,'audit:l1',lane='l1')
                before=None
                for n in (1,2,4):
                    expected=old.record_aggregate('key',aggregate(n))
                    actual=new.record_aggregate('key',aggregate(n))
                    assert actual==expected
                    if before:
                        new.confirm(before)
                        assert new.pending()==[actual]
                    before=actual
                new.confirm(actual);old.confirm(expected)
                assert new.pending()==old.pending()==[]
                actual=new.review(actual['incident_id'],'reviewer')
                expected=old.review(expected['incident_id'],'reviewer')
                assert actual==expected
                with pytest.raises(Conflict):new.record_aggregate('key',aggregate(5))
                new.clear_reviewed(actual['incident_id']);old.clear_reviewed(expected['incident_id'])
                assert new.is_cleared(actual['incident_id']) and old.is_cleared(expected['incident_id'])
                with pytest.raises(Conflict):new.import_row(actual)
            await c.run(domain)
    try:asyncio.run(run())
    finally:old.close()


def test_delivery_versions_restart_and_old_ack_do_not_remove_new(tmp_path):
    async def run():
        dep='audit_'+uuid4().hex
        async with opened(tmp_path,dep) as (store,c):
            def first():
                journal=DeliveryJournal(AuditLog(store,c,'audit:l1',lane='l1'),10,4096)
                journal.stage('key',b'old');journal.stage('key',b'new');journal.confirm('key',b'old')
                journal.save_history({'revision':7});assert journal.pending()==[('key',b'new')]
            await c.run(first)
        async with opened(tmp_path,dep) as (store,c):
            def recover():
                journal=DeliveryJournal(AuditLog(store,c,'audit:l1',lane='l1'),10,4096)
                assert journal.pending()==[('key',b'new')] and journal.history()=={'revision':7}
                journal.confirm('key',b'old');assert journal.pending()==[('key',b'new')]
            await c.run(recover)
    asyncio.run(run())


def test_audit_full_preserves_original_and_review_required(tmp_path):
    async def run():
        async with opened(tmp_path) as (store,c):
            def domain():
                log=AuditLog(store,c,'audit:l1',lane='l1',max_items=1,max_bytes=4096)
                first=log.record('2026-12-04','ONE')
                with pytest.raises(ValueError):log.clear_reviewed(first['incident_id'])
                with pytest.raises(Backpressure):log.record('2026-12-04','TWO')
                assert log.pending()==[first]
            await c.run(domain)
    asyncio.run(run())


def test_delivery_capacity_and_idempotent_stage(tmp_path):
    async def run():
        async with opened(tmp_path) as (store,c):
            def domain():
                journal=DeliveryJournal(AuditLog(store,c,'audit:l2',lane='l2'),1,4)
                journal.stage('key',b'four');journal.stage('key',b'four')
                with pytest.raises(Backpressure):journal.stage('other',b'1')
                assert journal.pending()==[('key',b'four')]
            await c.run(domain)
    asyncio.run(run())


def test_slow_reservation_exact_bytes_and_restart(tmp_path):
    async def run():
        dep='audit_'+uuid4().hex
        async with opened(tmp_path,dep) as (store,c):
            def domain():
                log=AuditLog(store,c,'audit:l2',lane='l2')
                assert log.reserve_once('2026-12-04',4,'a'*32,max_bytes=4,max_records=1)
                assert log.reserve_once('2026-12-04',4,'a'*32,max_bytes=4,max_records=1)
                with pytest.raises(Conflict):log.reserve_once('2026-12-04',3,'a'*32)
                assert not log.reserve_once('2026-12-04',1,'b'*32,max_bytes=4,max_records=1)
            await c.run(domain)
        async with opened(tmp_path,dep) as (store,c):
            def recover():
                log=AuditLog(store,c,'audit:l2',lane='l2')
                assert log.reserve_once('2026-12-04',4,'a'*32,max_bytes=4,max_records=1)
                assert log.tables['budgets'][('2026-12-04',)]['reserved_records']==1
            await c.run(recover)
    asyncio.run(run())


def test_l2_facade_owns_async_storage_and_enforces_thread(tmp_path):
    from threading import Thread
    from realtime.split_runtime.l2_audit_store import SegmentedL2Log
    from verification.native.async_storage.test_l1_storage import DLL,PROFILE,SMALL
    class Owner:
        lane='l2'
        async_storage_settings=dict(root=tmp_path,dll=DLL,dsn=os.environ['QMT_AS2_DSN'],
            deployment='audit_'+uuid4().hex,profile=PROFILE,config=SMALL)
        def guard(self):pass
    owner=Owner();log=SegmentedL2Log(owner);errors=[]
    try:
        row=log.record('2026-12-04','MOCK_ONLY')
        def other():
            try:log.get(row['incident_id'])
            except Exception as error:errors.append(error)
        thread=Thread(target=other);thread.start();thread.join(5)
        assert len(errors)==1 and isinstance(errors[0],RuntimeError)
    finally:log.close()
    log=SegmentedL2Log(owner)
    try:assert log.get(row['incident_id'])==row
    finally:log.close()


def test_recovered_delivery_limits_fail_closed(tmp_path):
    async def run():
        async with opened(tmp_path) as (store,c):
            def domain():
                log=AuditLog(store,c,'audit:l1',lane='l1');journal=DeliveryJournal(log,2,8)
                journal.stage('one',b'1');journal.stage('two',b'22')
                with pytest.raises(Backpressure):DeliveryJournal(log,1,8).pending()
                with pytest.raises(Backpressure):DeliveryJournal(log,2,2).pending()
                assert journal.pending()==[('one',b'1'),('two',b'22')]
            await c.run(domain)
    asyncio.run(run())
