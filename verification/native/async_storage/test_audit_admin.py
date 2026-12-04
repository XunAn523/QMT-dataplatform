import asyncio
from dataclasses import asdict
from hashlib import sha256
import json
import os
from uuid import uuid4
import pytest
from realtime.async_storage.audit_thread import ThreadAuditLog
from realtime.async_storage.audit import hashed
from realtime.async_storage.loss import L1LossSpool
from realtime.async_storage.metadata import canonical,Conflict
from realtime.intraday_quote_bars.l1_storage_contract import WalLoss
from realtime.split_runtime.infra import ProcessOwner
from realtime.split_runtime.storage import RealtimeStorage,SplitClickHouseBackend
from realtime.split_runtime.exception_admin import review_one
from verification.native.async_storage.test_l1_storage import opened,Owner,DLL,PROFILE,SMALL

pytestmark=pytest.mark.skipif('QMT_AS2_DSN' not in os.environ,reason='isolated PostgreSQL required')


def test_cleared_loss_survives_restart_and_late_confirmation_without_resurrection(tmp_path):
    async def run():
        dep='as5_'+uuid4().hex;loss=WalLoss('600900.SH',123,1,1,1,'CAPACITY_REJECTED')
        async with opened(tmp_path,dep) as (store,c):
            def first():
                spool=L1LossSpool(store,c,root=tmp_path/'l1-exception-spool-test',session_id='sdk',generation=1,fence=Owner(tmp_path),
                    max_records=10,max_payload_bytes=100000,max_disk_bytes=16*1024*1024,min_free_bytes=0)
                spool.record(loss);key=spool.id_for(loss)
                proof=hashed(dict(incident_id=key,trading_date='2026-12-03',recorded_at_utc_ns=1,incident_state='PLANNED',
                    symbol=loss.symbol,code='L1_WAL_LOSS',details=spool._encode(loss),reviewed=1,reviewer='operator',reviewed_at_utc_ns=2))
                spool.clear_reviewed(key,proof)
                assert spool.pending(limit=10)==() and spool.unsynced(limit=10)==()
                return key
            key=await c.run(first)
        async with opened(tmp_path,dep) as (store,c):
            def recovered():
                spool=L1LossSpool(store,c,root=tmp_path/'l1-exception-spool-test',session_id='sdk',generation=1,fence=Owner(tmp_path),
                    max_records=10,max_payload_bytes=100000,max_disk_bytes=16*1024*1024,min_free_bytes=0)
                assert spool.record(loss) and spool.mark_applied(key) and spool.mark_synced(key,expected_state='APPLIED')
                assert spool.pending(limit=10)==() and spool.unsynced(limit=10)==()
                assert spool.tables['cleared'][(key,)]['review']['reviewer']=='operator'
            await c.run(recovered)
    asyncio.run(run())


@pytest.mark.skipif('QMT_FIT_CH_PORT' not in os.environ,reason='isolated ClickHouse required')
@pytest.mark.parametrize('loss_case',[False,True])
def test_stopped_audit_review_and_clear_has_exact_ch_confirmation(tmp_path,monkeypatch,loss_case):
    monkeypatch.setenv('QMT_STORAGE_DSN',os.environ['QMT_AS2_DSN'])
    root=tmp_path/'realtime-split';owner=ProcessOwner(root,'l1')
    database='data_platform_realtime_it_'+uuid4().hex
    settings=dict(root=tmp_path/'audit',dll=DLL,dsn=os.environ['QMT_AS2_DSN'],deployment='as5_'+uuid4().hex,profile=PROFILE,config=SMALL)
    owner.async_storage_settings=settings
    loss_settings=dict(settings,root=tmp_path/'loss-store',deployment='as5_loss_'+uuid4().hex)
    loss_row=None
    if loss_case:
        from realtime.intraday_quote_bars.l1_exception_sync import exception_row
        from realtime.async_storage.events import EventStore
        from realtime.async_storage.continuation import Continuation
        from realtime.split_runtime.protocol import timestamp
        async def seed_loss():
            store=await EventStore.open(**loss_settings);c=Continuation()
            try:
                def domain():
                    spool=L1LossSpool(store,c,root=root/'l1-exception-spool-test',session_id='sdk',generation=1,fence=owner,
                        max_records=100000,max_payload_bytes=8*1024*1024,max_disk_bytes=32*1024*1024,min_free_bytes=0)
                    spool.record(WalLoss('600900.SH',timestamp('2026-12-03',9,30)//60000000000,1,1,1,'CAPACITY_REJECTED'))
                    return exception_row(spool.pending(limit=1)[0],source_identity=spool.source_identity)
                return await c.run(domain)
            finally:await store.close()
        loss_row=asyncio.run(seed_loss())
    backend=SplitClickHouseBackend(endpoint='http://127.0.0.1:'+os.environ['QMT_FIT_CH_PORT'],database=database,
        credentials=lambda:(os.environ['QMT_FIT_CH_USER'],os.environ['QMT_FIT_CH_PASSWORD']),timeout_seconds=5)
    try:
        storage=RealtimeStorage(backend,owner);storage.provision()
        log=ThreadAuditLog(owner)
        try:
            row=log.import_row(loss_row) if loss_case else log.record('2026-12-03','MOCK_ONLY',details={'decimal':'0.00000000000000000001'})
            assert storage.write('exception:seed',dict(lane='l1',row=row))=='CONFIRMED'
        finally:log.close()
    finally:owner.close()
    credential=tmp_path/'clickhouse.json'
    credential.write_bytes(canonical(dict(url=backend._endpoint,usr=os.environ['QMT_FIT_CH_USER'],pwd=os.environ['QMT_FIT_CH_PASSWORD'])))
    config=dict(schema='qmt.async-audit-admin.v1',owner_root=root,storage={k:v for k,v in settings.items() if k not in {'dsn'}},
        clickhouse_config=credential,database=database)
    if loss_case:config['loss_storage']={k:v for k,v in loss_settings.items() if k!='dsn'}
    try:
        result=review_one(config,lane='l1',incident_id=row['incident_id'],reviewer='operator',clear=True)
        assert result['reviewed'] and result['cleared']
        owner=ProcessOwner(root,'l1');owner.async_storage_settings=settings
        try:
            log=ThreadAuditLog(owner)
            try:assert log.is_cleared(row['incident_id']) and log.get(row['incident_id']) is None
            finally:log.close()
        finally:owner.close()
    finally:backend._query('DROP DATABASE IF EXISTS '+database+' SYNC')
