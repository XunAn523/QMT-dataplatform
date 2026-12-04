import asyncio
import os
from uuid import uuid4
import pytest
from realtime.async_storage.events import EventStore
from realtime.async_storage.gate import AsyncOneShotGate
from realtime.async_storage.metadata import Backpressure,Conflict
from verification.native.async_storage.test_l1_storage import DLL,PROFILE,SMALL,keys

pytestmark=pytest.mark.skipif(not os.environ.get('QMT_AS2_DSN'),reason='isolated real PostgreSQL required')


def test_gate_restart_never_regrants_used_key_or_writes_duplicate_payload(tmp_path):
    async def run():
        settings=dict(root=tmp_path,dll=DLL,dsn=os.environ['QMT_AS2_DSN'],deployment='gate_'+uuid4().hex,profile=PROFILE,config=SMALL)
        for index in range(2):
            store=await EventStore.open(**settings)
            try:
                gate=await AsyncOneShotGate.open(store,trading_date='2026-12-03',max_entries=1)
                assert await gate.reserve(**keys()[0])==(index==0)
                count=store.journal.count
                for _ in range(20):assert await gate.reserve(**keys()[0]) is False
                with pytest.raises(Backpressure):await gate.reserve(**keys()[1])
                assert store.journal.count==count
                with pytest.raises(Conflict):await AsyncOneShotGate.open(store,trading_date='2026-12-03',max_entries=2)
            finally:await store.close()
    asyncio.run(run())
