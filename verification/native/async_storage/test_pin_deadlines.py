"""Keep the same lease deadline while distinguishing before/after COMMIT."""
import asyncio
from contextlib import asynccontextmanager
import os
import pytest
from realtime.async_storage.metadata import Policy,Receipt,Unavailable,CommitUnknown
from verification.native.async_storage.test_metadata import service,Proofs,HASH,PAYLOAD

pytestmark=pytest.mark.skipif(not os.environ.get('QMT_AS2_DSN'),reason='isolated PostgreSQL required')


def test_expired_pin_before_commit_rolls_back_and_is_unavailable():
    async def run():
        async def fault(phase,db,op):
            if phase=='before_commit' and op=='held-receipt':await asyncio.sleep(2)
        async with service(policy=Policy(timeout_seconds=.5),fault=fault) as (store,proofs):
            proofs.receipts['r']=Receipt('r','stream',1,1,1,HASH,len(PAYLOAD),{'path':'r'},'local_durable')
            with pytest.raises(Unavailable) as error:await store.register_receipt('held-receipt','r')
            assert not isinstance(error.value,CommitUnknown)
            assert await store.reconcile('held-receipt') is None
            async with store.pool.acquire() as db:
                assert not await db.fetchval('SELECT 1 FROM qmt_storage.receipts WHERE deployment=$1',store.deployment)
    asyncio.run(run())


def test_expired_pin_after_commit_requires_original_identity_reconciliation():
    class SlowRelease(Proofs):
        @asynccontextmanager
        async def pin(self,key):
            yield self.receipts[key]
            await asyncio.sleep(2)
    async def run():
        proofs=SlowRelease()
        async with service(policy=Policy(timeout_seconds=.5),proofs=proofs) as (store,_):
            proofs.receipts['r']=Receipt('r','stream',1,1,1,HASH,len(PAYLOAD),{'path':'r'},'local_durable')
            with pytest.raises(CommitUnknown):await store.register_receipt('committed-receipt','r')
            assert (await store.reconcile('committed-receipt')).value['receipt_id']=='r'
            async with store.pool.acquire() as db:
                assert await db.fetchval('SELECT count(*) FROM qmt_storage.receipts WHERE deployment=$1',store.deployment)==1
    asyncio.run(run())
