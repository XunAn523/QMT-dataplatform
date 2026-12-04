"""Real PostgreSQL contract tests. Only upstream durable payload proofs are fake.

No in-memory database stands in for PostgreSQL. The controlled verifier models
an AS1 completion ledger; AS3 separately exercises the native Journal adapter.
"""
import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from hashlib import sha256
import os
from pathlib import Path
import subprocess
import time
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest

from realtime.async_storage.metadata import (Metadata, Policy, Receipt, DecisionKey,
    Conflict, Backpressure, Unavailable, CommitUnknown)
from realtime.async_storage.fence import ClusterFence

DSN = os.environ.get('QMT_AS2_DSN')
pytestmark = pytest.mark.skipif(not DSN, reason='isolated real PostgreSQL DSN required')
PROFILE = sha256(b'AS2 mock profile').hexdigest()
PAYLOAD = b'{"amount":"0.1000000000000000000001","null":null}'
HASH = sha256(PAYLOAD).hexdigest()
KEY = DecisionKey('2026-12-03','000001.SZ','1m',1)


class Proofs:
    def __init__(self):
        self.receipts = {}
        self.held = 0
        self.bad_object = self.bad_projection = False

    @asynccontextmanager
    async def pin(self, *args):
        self.held += 1
        try:
            if len(args) == 1:
                if args[0] not in self.receipts:
                    raise Conflict('no native durable receipt in controlled ledger')
                yield self.receipts[args[0]]
            elif isinstance(args[0], dict):
                if self.bad_object:
                    raise Conflict('object bytes differ')
                yield args[0]
            else:
                if self.bad_projection:
                    raise Conflict('ClickHouse readback differs')
                yield {'replicas':['mock-local'], 'rows_sha256':args[1]['rows_sha256'].hex()}
        finally:
            self.held -= 1


@asynccontextmanager
async def service(**kwargs):
    proofs = kwargs.pop('proofs', Proofs())
    dep = kwargs.pop('deployment', 't_'+uuid4().hex)
    store = await Metadata.open(DSN,dep,1,PROFILE,receipts=proofs,objects=proofs,projection=proofs,**kwargs)
    try:
        yield store, proofs
    finally:
        await store.close()


async def receipt(store, proofs, key='r1', seq=1, payload=PAYLOAD, **kw):
    proofs.receipts[key] = Receipt(key,'stream',1,seq,seq,sha256(payload).hexdigest(),len(payload),{'path':key},'local_durable')
    proofs.receipts[key] = replace(proofs.receipts[key],**kw)
    await store.register_receipt('register_'+key,key)
    return key


def test_deployment_fence_has_no_shared_lock_upgrade_and_rejects_maintenance():
    async def run():
        async with service() as (store,proofs):
            for round_ in range(4):
                await asyncio.gather(*(store.state_batch('parallel:'+str(round_)+':'+str(i),'fence-test',
                    [('key'+str(i),round_+1,str(round_).encode())]) for i in range(4)))
            assert len(await store.state_page('fence-test'))==4
            async with store.pool.acquire() as db:
                await db.execute('UPDATE qmt_storage.deployments SET maintenance=true WHERE deployment=$1',store.deployment)
            with pytest.raises(Unavailable):await store.state_batch('after-maintenance','fence-test',[('late',1,b'blocked')])
            async with store.pool.acquire() as db:
                assert not await db.fetchval("SELECT 1 FROM qmt_storage.session_state WHERE deployment=$1 AND key='late'",store.deployment)
    asyncio.run(run())


async def archived(store, proofs, n, *, gap=False):
    rid = await receipt(store,proofs,'r'+str(n),n)
    bid = 'batch'+str(n)
    await store.manifest('manifest'+str(n),batch_id=bid,receipt_id=rid,run='run',shard='0',first_seq=n,last_seq=n,
        row_count=1,rows_sha256=HASH,metadata={'run':'run','shard':'0','day':'2026-12-03','profile':PROFILE},
        gaps=[[n,n,'mock_gap']] if gap else [])
    await store.archive_object('object'+str(n),bid,{'path':bid+'.parquet','sha256':HASH,'group':0})
    return bid


def test_racing_publication_and_used_key_content_change():
    async def run():
        async with service() as (s,p):
            await receipt(s,p)
            results = await asyncio.gather(*(s.reserve('op'+str(i),[KEY],'r1',HASH) for i in range(12)))
            assert sum(r.value['won'][0] for r in results) == 1
            assert (await s.reserve('changed',[KEY],'r1','1'*64)).value['won'] == [False]
            winner = next(i for i,r in enumerate(results) if r.value['won'][0])
            retried = await s.reserve('op'+str(winner),[KEY],'r1',HASH)
            assert retried.replayed and retried.value['won'] == [False]
            with pytest.raises(Conflict):
                await s.reserve('op'+str(winner),[KEY],'r1','2'*64)
    asyncio.run(run())


@pytest.mark.parametrize('count',[1,2,3,4,5])
def test_reservation_batch_boundaries(count):
    async def run():
        async with service() as (s,p):
            await receipt(s,p)
            keys = [replace(KEY,period=k) for k in ('1m','5m','15m','30m','60m')[:count]]
            assert (await s.reserve('all',keys,'r1',HASH)).value['won'] == [True]*count
            for invalid in ([],[KEY,KEY],keys+[replace(KEY,label_ns=i+2) for i in range(6)]):
                with pytest.raises(ValueError):
                    await s.reserve('bad'+str(len(invalid)),invalid,'r1',HASH)
            with pytest.raises(ValueError):
                await s.reserve('days',[KEY,replace(KEY,trading_date='2026-12-04')],'r1',HASH)
    asyncio.run(run())


def test_state_barrier_rollback_exact_bytes_and_revisions():
    async def run():
        async with service() as (s,p):
            await s.state_batch('state1','l1',[('cursor',1,PAYLOAD),('other',0,b'null')])
            with pytest.raises(Conflict):
                await s.state_batch('state_fail','l1',[('other',1,b'new'),('cursor',0,b'rollback')])
            rows = await s.state_page('l1')
            assert [(r['key'],r['revision'],r['payload']) for r in rows] == [('cursor',1,PAYLOAD),('other',0,b'null')]
            assert await s.reconcile('state_fail') is None
            with pytest.raises(Conflict):
                await s.reserve('no_receipt',[KEY],'missing',HASH)
            assert (await s.state_page('l1'))[0]['payload'] == PAYLOAD
    asyncio.run(run())


def test_commit_response_lost_suppresses_publish():
    async def run():
        async def fault(stage,db,op):
            if stage == 'after_commit' and op == 'reserve':
                raise ConnectionResetError('injected lost reply')
        async with service(fault=fault) as (s,p):
            await receipt(s,p)
            with pytest.raises(CommitUnknown):
                await s.reserve('reserve',[KEY],'r1',HASH)
            s.fault = None
            result = await s.reconcile('reserve')
            assert result.replayed and result.value == {'used':[True],'won':[False]}
            assert (await s.reserve('reserve',[KEY],'r1',HASH)).value['won'] == [False]
            assert (await s.reserve('new_operation',[KEY],'r1',HASH)).value['won'] == [False]
    asyncio.run(run())


def test_disconnect_before_commit_rolls_back():
    async def run():
        async def fault(stage,db,op):
            if stage == 'before_commit' and op == 'reserve':
                killer = await asyncpg.connect(DSN)
                try:
                    await killer.execute('SELECT pg_terminate_backend($1)',db.get_server_pid())
                    await asyncio.sleep(0.05)
                finally:
                    await killer.close()
        async with service(fault=fault) as (s,p):
            await receipt(s,p)
            with pytest.raises(Unavailable):
                await s.reserve('reserve',[KEY],'r1',HASH)
            s.fault = None
            assert await s.reconcile('reserve') is None
            assert (await s.reserve('reserve',[KEY],'r1',HASH)).value['won'] == [True]
    asyncio.run(run())


def test_outbox_old_ack_cannot_delete_new_revision():
    async def run():
        async with service() as (s,p):
            await receipt(s,p); await receipt(s,p,'r2',2,b'new')
            await s.put_outbox('put1','bars','k',1,'r1',{'period':'1m'})
            await s.put_outbox('put2','bars','k',2,'r2',{'period':'1m'})
            assert not (await s.ack_outbox('ack1','bars','k',1,HASH)).value['deleted']
            assert not (await s.ack_outbox('wrong_hash','bars','k',2,HASH)).value['deleted']
            assert (await s.outbox_page('bars'))[0]['revision'] == 2
            with pytest.raises(Conflict):
                await s.put_outbox('regress','bars','k',1,'r1',{})
            with pytest.raises(Conflict):
                await s.put_outbox('same_revision_changed','bars','k',2,'r1',{})
            h = sha256(b'new').hexdigest()
            assert (await s.ack_outbox('ack2','bars','k',2,h)).value['deleted']
            assert not await s.outbox_page('bars')
            assert (await s.put_outbox('late_enqueue','bars','k',2,'r2',{'period':'1m'})).value['already_acknowledged']
            assert not await s.outbox_page('bars')
    asyncio.run(run())


def test_unverified_old_epoch_and_conflicting_receipts_rejected():
    async def run():
        async with service() as (s,p):
            with pytest.raises(Conflict):
                await s.register_receipt('missing','fake')
            with pytest.raises(Conflict):
                await receipt(s,p,'old',epoch=2)
            await receipt(s,p)
            p.receipts['r1'] = replace(p.receipts['r1'],payload_sha256='3'*64)
            with pytest.raises(Conflict):
                await s.register_receipt('different_op','r1')
            assert p.held == 0
    asyncio.run(run())


def test_receipt_pin_held_until_commit():
    async def run():
        p = Proofs()
        async def fault(stage,db,op):
            if op == 'register_r1':
                assert p.held == 1
                if stage == 'before_commit':
                    assert await db.fetchval("SHOW synchronous_commit") == 'on'
        async with service(proofs=p,fault=fault) as (s,_):
            await receipt(s,p)
            assert p.held == 0
    asyncio.run(run())


def test_nonblocking_locks_timeout_and_bounded_admission():
    async def run():
        async with service(policy=Policy(timeout_seconds=0.25,max_inflight=1,pool_size=1)) as (s,p):
            blocker = await asyncpg.connect(DSN)
            tx = blocker.transaction(); await tx.start()
            await blocker.execute('SELECT 1 FROM qmt_storage.deployments WHERE deployment=$1 FOR UPDATE',s.deployment)
            task = asyncio.create_task(s.state_batch('blocked','l1',[('a',1,b'a')]))
            ticks = 0
            try:
                await asyncio.sleep(0.03)
                with pytest.raises(Backpressure):
                    await s.state_batch('overflow','l1',[('b',1,b'b')])
                while not task.done():
                    ticks += 1; await asyncio.sleep(0.01)
                with pytest.raises(Unavailable):
                    await task
                assert ticks >= 10
            finally:
                await tx.rollback(); await blocker.close()
            assert s._inflight == s._bytes == 0
            s.policy = replace(s.policy,timeout_seconds=5.0)
            assert not await s.state_page('l1')
    asyncio.run(run())


def test_tasks_versioned_monotonic_and_recoverable():
    async def run():
        async with service() as (s,p):
            body = {'reason':'cumulative rollback','reviewed':False}
            for status in ('PLANNED','APPLIED','CONFIRMED'):
                assert (await s.task(status,'loss','incident',1,status,body)).value['status'] == status
            with pytest.raises(Conflict):
                await s.task('regress','loss','incident',1,'APPLIED',body)
            with pytest.raises(Conflict):
                await s.task('changed','loss','incident',1,'CONFIRMED',{})
            assert (await s.task('review','loss','incident',2,'PLANNED',{'reviewed':True})).value['version'] == 2
            assert (await s.reconcile('review')).value['version'] == 2
            assert (await s.task_page('loss'))[0]['payload'] == {'reviewed':True}
    asyncio.run(run())


def test_manifest_prefix_seal_and_content_conflict():
    async def run():
        async with service() as (s,p):
            await archived(s,p,1)
            with pytest.raises(Conflict):
                await archived(s,p,3)
            await archived(s,p,2)
            with pytest.raises(Conflict):
                await s.seal_stream('bad_seal','run','0',1)
            await s.seal_stream('seal','run','0',2)
            with pytest.raises(Conflict):
                await archived(s,p,3)
            b = await s.batch('batch1')
            assert b['first_seq'] == b['last_seq'] == 1 and b['rows_sha256'].hex() == HASH
            with pytest.raises(Conflict):
                await s.manifest('conflict',batch_id='batch1',receipt_id='r1',run='run',shard='0',first_seq=1,last_seq=1,
                    row_count=1,rows_sha256='2'*64,metadata={'run':'run','shard':'0','day':'2026-12-03','profile':PROFILE})
    asyncio.run(run())


def test_out_of_order_import_and_snapshot_cut():
    async def run():
        async with service() as (s,p):
            await s.generation('gen','gen',activate=True)
            for n in (1,2):
                await archived(s,p,n)
                await s.begin_import('begin'+str(n),'gen','batch'+str(n))
            assert (await s.finish_import('finish2','gen','batch2')).value['promoted'] == []
            early = await s.snapshot('snap0','early',profile=PROFILE)
            assert early.value['coverage'][0]['queryable_prefix'] == 0
            assert (await s.finish_import('finish1','gen','batch1')).value['promoted'] == ['batch1','batch2']
            assert (await s.snapshot_page('early'))['batches'] == []
            late = await s.snapshot('snap1','late',profile=PROFILE)
            assert late.value['coverage'][0]['queryable_prefix'] == 2
            assert [b['batch_id'] for b in (await s.snapshot_page('late'))['batches']] == ['batch1','batch2']
    asyncio.run(run())


def test_bad_projection_quarantine_and_object_verification():
    async def run():
        async with service() as (s,p):
            await s.generation('gen','gen',activate=True)
            p.bad_object = True
            with pytest.raises(Conflict):
                await archived(s,p,1)
            assert (await s.batch('batch1'))['object_reference'] is None
            p.bad_object = False
            await archived(s,p,1)
            await s.begin_import('begin','gen','batch1')
            p.bad_projection = True
            with pytest.raises(Conflict):
                await s.finish_import('finish','gen','batch1')
            await s.fail_import('quarantine','gen','batch1',conflict=True,error='row content differs')
            with pytest.raises(Conflict):
                await s.begin_import('retry','gen','batch1')
            snap = await s.snapshot('snap','snap',profile=PROFILE)
            assert snap.value['coverage'][0]['queryable_prefix'] == 0
            assert snap.value['coverage'][0]['gaps'] == [[1,1,'ClickHouse quarantined']]
    asyncio.run(run())


def test_snapshot_gc_race_and_recovery_reference():
    async def run():
        async with service() as (s,p):
            await s.generation('gen','gen',activate=True)
            await archived(s,p,1); await s.seal_stream('seal','run','0',1)
            await s.begin_import('begin','gen','batch1'); await s.finish_import('finish','gen','batch1')
            async with s.pool.acquire() as db:
                cut = await db.fetchval('SELECT (extract(epoch from clock_timestamp())*1000000000)::bigint')
            results = await asyncio.gather(s.snapshot('snapshot','snap',profile=PROFILE),
                s.retire('retire','batch1',trading_day_before='2026-12-04',created_before_ns=cut),return_exceptions=True)
            snap, retired = results
            assert not isinstance(snap,Exception)
            if isinstance(retired,Conflict):
                assert len((await s.snapshot_page('snap'))['batches']) == 1
                await s.release_snapshot('release','snap')
                await s.put_outbox('pending','repairs','b',1,'r1',{})
                with pytest.raises(Conflict):
                    await s.retire('outbox_pinned','batch1',trading_day_before='2026-12-04',created_before_ns=cut)
                await s.ack_outbox('ack','repairs','b',1,HASH)
                retired = await s.retire('retire','batch1',trading_day_before='2026-12-04',created_before_ns=cut)
            else:
                assert (await s.snapshot_page('snap'))['batches'] == []
            assert (await s.batch('batch1'))['retired']
            with pytest.raises(Conflict):
                await s.put_outbox('too_late','repairs','new',1,'r1',{})
            with pytest.raises(Conflict):
                await s.confirm_gc('wrong_gc','batch1',{'path':'wrong'})
            await s.confirm_gc('gc','batch1',retired.value['reference'])
    asyncio.run(run())


def test_real_commit_wait_timeout_has_unknown_result():
    async def run():
        async with service() as (s,p):
            await receipt(s,p)
            admin = await asyncpg.connect(DSN)
            probe = await asyncpg.connect(DSN)
            pending = None
            try:
                await admin.execute('SET synchronous_commit=off')  # Only fault-control connection.
                await admin.execute("ALTER SYSTEM SET synchronous_standby_names='ANY 1 (as2_missing)'")
                await admin.execute('SELECT pg_reload_conf()')
                for _ in range(100):
                    if await admin.fetchval('SHOW synchronous_standby_names') == 'ANY 1 (as2_missing)':
                        break
                    await asyncio.sleep(0.01)
                assert await admin.fetchval('SHOW synchronous_standby_names') == 'ANY 1 (as2_missing)'
                # The checkpointer publishes SyncStandbysDefined asynchronously
                # after reload. Observe a real waiter before injecting COMMIT
                # uncertainty; SHOW alone is not evidence that the barrier is live.
                async def force_wal():
                    await probe.execute('UPDATE qmt_storage.operations SET result=result WHERE deployment=$1',s.deployment)
                waiting = False
                for _ in range(200):
                    if pending is None or pending.done():
                        if pending is not None:
                            await pending
                        pending = asyncio.create_task(force_wal())
                    waiting = await admin.fetchval("SELECT wait_event='SyncRep' FROM pg_stat_activity WHERE pid=$1",probe.get_server_pid())
                    if waiting:
                        break
                    await asyncio.sleep(0.05)
                assert waiting, 'replication fault setup never reached a real SyncRep waiter'
                s.policy = replace(s.policy,timeout_seconds=1.0)
                with pytest.raises(CommitUnknown):
                    await s.reserve('real_unknown',[KEY],'r1',HASH)
            finally:
                await admin.execute('ALTER SYSTEM RESET synchronous_standby_names')
                await admin.execute('SELECT pg_reload_conf()')
                for _ in range(100):
                    if await admin.fetchval('SHOW synchronous_standby_names') == '':
                        break
                    await asyncio.sleep(0.01)
                await admin.close()
                s.policy = replace(s.policy,timeout_seconds=5.0)
                if pending is not None:
                    try:
                        await asyncio.wait_for(pending,10)
                    except TimeoutError:
                        probe.terminate()
                await probe.close()
            resolved = await s.reconcile('real_unknown')
            assert resolved is not None and resolved.value == {'used':[True],'won':[False]}
    asyncio.run(run())


def test_generation_switch_snapshot_keeps_old_generation():
    async def run():
        async with service() as (s,p):
            await s.generation('g1','g1',activate=True)
            await archived(s,p,1)
            await s.begin_import('begin1','g1','batch1'); await s.finish_import('finish1','g1','batch1')
            await s.snapshot('old','old',profile=PROFILE)
            await s.generation('g2','g2')
            with pytest.raises(Conflict):
                await s.generation('early_switch','g2',activate=True,expected_active='g1')
            await s.begin_import('begin2','g2','batch1'); await s.finish_import('finish2','g2','batch1')
            await s.generation('switch','g2',activate=True,expected_active='g1')
            assert (await s.snapshot_page('old'))['snapshot']['generation'] == 'g1'
            assert (await s.snapshot('new','new',profile=PROFILE)).value['generation'] == 'g2'
            with pytest.raises(Conflict):
                await s.generation('stale','g1',activate=True,expected_active='g1')
    asyncio.run(run())


def test_pg_restart_recovers_decisions_tasks_and_snapshot():
    async def run():
        dep = 'restart_'+uuid4().hex
        async with service(deployment=dep) as (s,p):
            await s.generation('gen','gen',activate=True); await archived(s,p,1)
            await s.reserve('reserve',[KEY],'r1',HASH)
            await s.task('task','exception','e',1,'PLANNED',{'value':'0.001'})
            await s.begin_import('begin','gen','batch1'); await s.finish_import('finish','gen','batch1')
            await s.snapshot('snapshot','snap',profile=PROFILE)
            await s.put_outbox('outbox','bars','k',1,'r1',{})
        container = os.environ['QMT_AS2_CONTAINER']
        result = await asyncio.create_subprocess_exec('docker','restart','--time','2',container,
                                                      stdout=asyncio.subprocess.DEVNULL,stderr=asyncio.subprocess.PIPE)
        assert await result.wait() == 0
        for i in range(100):
            try:
                db = await asyncpg.connect(DSN,timeout=1); await db.close(); break
            except (OSError,asyncpg.PostgresError):
                await asyncio.sleep(0.1)
        async with service(deployment=dep) as (s,p):
            assert (await s.reconcile('reserve')).value['won'] == [False]
            assert (await s.reconcile('task')).value['status'] == 'PLANNED'
            assert len((await s.snapshot_page('snap'))['batches']) == 1
            assert len(await s.outbox_page('bars')) == 1
    asyncio.run(run())


def test_epoch_change_rejects_late_ack():
    async def run():
        async with service() as (s,p):
            await receipt(s,p); await s.put_outbox('put','bars','k',1,'r1',{})
            db = await asyncpg.connect(DSN)
            try:
                await db.execute('UPDATE qmt_storage.deployments SET epoch=2 WHERE deployment=$1',s.deployment)
            finally:
                await db.close()
            with pytest.raises(Conflict):
                await s.ack_outbox('old_ack','bars','k',1,HASH)
            with pytest.raises(Conflict):
                await s.state_page('l1')
    asyncio.run(run())


def test_cluster_requires_replication_policy_and_backend_fence():
    async def run():
        with pytest.raises(ValueError):
            async with service(policy=Policy(mode='cluster')):
                pass
        with pytest.raises(ValueError):
            async with service(policy=Policy(mode='cluster',synchronous_standbys='ANY 1 (standby)'),fence=lambda db: None):
                pass
        term = SimpleNamespace(scope='scope',owner='old',epoch=1,route_epoch=1,source_epoch=1,profile=PROFILE,lease=1)
        async def authority(term,state):
            assert state == 'ACTIVE'
        fence = ClusterFence(term,authority)
        with pytest.raises(Unavailable):
            async with service(policy=Policy(mode='cluster',synchronous_standbys='ANY 1 (standby)'),fence=fence):
                pass
        # Backend fencing also works independently of the replica qualification.
        db = await asyncpg.connect(DSN)
        try:
            await db.execute((Path(__file__).resolve().parents[3]/'realtime/cluster/schema.sql').read_text())
            await db.execute('INSERT INTO qmt_cluster.fences VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(scope) '
                             'DO UPDATE SET owner_name=excluded.owner_name,owner_epoch=excluded.owner_epoch',
                             'scope','new',2,1,1,PROFILE,1)
            async with db.transaction():
                with pytest.raises(Conflict):
                    await fence(db)
        finally:
            await db.close()
    asyncio.run(run())


def test_slow_proof_admission_is_bounded_before_database():
    async def run():
        entered, release = asyncio.Event(), asyncio.Event()
        class SlowProof(Proofs):
            @asynccontextmanager
            async def pin(self, handle):
                entered.set()
                await release.wait()
                async with super().pin(handle) as value:
                    yield value
        p = SlowProof()
        async with service(proofs=p,policy=Policy(max_inflight=1)) as (s,_):
            p.receipts['r1'] = Receipt('r1','stream',1,1,1,HASH,len(PAYLOAD),{'path':'r1'},'local_durable')
            pending = asyncio.create_task(s.register_receipt('r1','r1'))
            await entered.wait()
            with pytest.raises(Backpressure):
                await s.state_page('l1')
            release.set()
            assert (await pending).value['receipt_id'] == 'r1'
            assert s._inflight == s._bytes == 0 and not s._ticket_holders
    asyncio.run(run())


def test_proof_deadline_and_request_budget_leave_no_false_receipt():
    async def run():
        class SlowProof(Proofs):
            @asynccontextmanager
            async def pin(self, handle):
                await asyncio.sleep(1)
                yield None
        async with service(proofs=SlowProof()) as (s,p):
            s.policy = replace(s.policy,timeout_seconds=0.1)
            with pytest.raises(Unavailable):
                await s.register_receipt('r1','r1')
            s.policy = replace(s.policy,timeout_seconds=5)
            assert await s.reconcile('r1') is None
            with pytest.raises(ValueError):
                await s.state_batch('oversize','l1',[('large',1,b'x'*(1024*1024+1))])
            assert not await s.state_page('l1')
    asyncio.run(run())


def test_cancellation_during_begin_discards_connection(monkeypatch,recwarn):
    async def run():
        async with service() as (s,p):
            original=asyncpg.transaction.Transaction.start
            begun=[]
            async def held(tx):
                await original(tx)
                begun.append(tx._connection)
                await asyncio.sleep(1)
            with monkeypatch.context() as patch:
                patch.setattr(asyncpg.transaction.Transaction,'start',held)
                s.policy=replace(s.policy,timeout_seconds=.1)
                with pytest.raises(Unavailable):await s.state_page('l1')
            assert begun and begun[0].is_closed()
            s.policy=replace(s.policy,timeout_seconds=5)
            assert await s.state_page('l1')==[]
            assert not [w for w in recwarn if issubclass(w.category,asyncpg.InterfaceWarning)]
    asyncio.run(run())
