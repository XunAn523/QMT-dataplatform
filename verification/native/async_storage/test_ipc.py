"""Real Journal/PG IPC contracts, including restart and multi-consumer pruning."""
import asyncio
from dataclasses import replace
import os
from uuid import uuid4

import pytest
from realtime.async_storage.ipc import AsyncIpcBus
from realtime.runtime.ipc import IpcTopicConfig,IpcError,IpcBackpressure
from realtime.async_storage.metadata import Conflict
from verification.native.async_storage.test_l1_storage import DLL,PROFILE
from verification.native.async_storage.test_lifecycle import CONFIG

pytestmark=pytest.mark.skipif(not os.environ.get('QMT_AS2_DSN'),reason='isolated real PostgreSQL required')
TOPICS=(IpcTopicConfig('raw','source',('fit','audit'),2),IpcTopicConfig('control','source',('fit',),2))


async def opened(root,role,dep,topics=TOPICS):
    return await AsyncIpcBus.open(root,role=role,topics=topics,dll=DLL,dsn=os.environ['QMT_AS2_DSN'],
                                 deployment=dep,profile=PROFILE,config=CONFIG)


def test_restart_exact_dedup_multi_consumer_capacity_and_pruning(tmp_path):
    async def run():
        dep='ipc_'+uuid4().hex
        source=await opened(tmp_path,'source',dep);fit=await opened(tmp_path,'fit',dep);audit=await opened(tmp_path,'audit',dep)
        try:
            first=await source.publish('raw',{'value':1},idempotency_key='a')
            assert await source.publish('raw',{'value':1},idempotency_key='a')==first
            with pytest.raises(IpcError):await source.publish('raw',{'value':2},idempotency_key='a')
            second=await source.publish('raw',{'value':2},idempotency_key='b')
            with pytest.raises(IpcBackpressure):await source.publish('raw',{'value':3},idempotency_key='c')
            assert await fit.read('raw',max_messages=10)==(first,second)
            await fit.acknowledge(first);await fit.acknowledge(second)
            with pytest.raises(IpcBackpressure):await source.publish('raw',{'value':3},idempotency_key='c')
            await audit.close();audit=await opened(tmp_path,'audit',dep)
            assert await audit.read('raw',max_messages=1)==(first,)
            await audit.acknowledge(first);await audit.acknowledge(second)
            third=await source.publish('raw',{'value':3},idempotency_key='a')
            assert third.sequence==3
            await fit.close();fit=await opened(tmp_path,'fit',dep)
            assert await fit.read('raw',max_messages=2)==(third,)
        finally:
            await source.close();await fit.close();await audit.close()
        assert not list(tmp_path.rglob('*.sqlite*'))
    asyncio.run(run())


def test_atomic_multi_topic_ack_rejects_forgery_and_preserves_cursors(tmp_path):
    async def run():
        dep='ipc_'+uuid4().hex;source=await opened(tmp_path,'source',dep);fit=await opened(tmp_path,'fit',dep)
        try:
            raw=await source.publish('raw',{'value':1},idempotency_key='a')
            control=await source.publish('control',{'value':2},idempotency_key='b')
            with pytest.raises(IpcError):await fit.acknowledge_many((raw,replace(control,payload={'value':3})))
            assert await fit.read('raw',max_messages=2)==(raw,)
            assert await fit.read('control',max_messages=2)==(control,)
            await fit.acknowledge_many((raw,control))
            with pytest.raises(IpcError):await fit.acknowledge(raw)
        finally:await source.close();await fit.close()
    asyncio.run(run())


def test_role_owner_and_configuration_are_fixed(tmp_path):
    async def run():
        dep='ipc_'+uuid4().hex;source=await opened(tmp_path,'source',dep)
        try:
            with pytest.raises(Conflict):await opened(tmp_path,'source',dep)
            with pytest.raises(IpcError):await opened(tmp_path,'fit',dep,topics=TOPICS[:1])
            with pytest.raises(IpcError):await source.read('raw',max_messages=1)
        finally:await source.close()
    asyncio.run(run())
