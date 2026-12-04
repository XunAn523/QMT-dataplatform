"""Asynchronous durable topics; Journal payloads precede PG cursors and ACKs."""
import asyncio
from dataclasses import asdict
from hashlib import sha256
import json
from pathlib import Path
from uuid import uuid4

from .events import EventStore
from .metadata import canonical,Conflict
from .rotation import SetLock,joined
from realtime.runtime.ipc import IpcTopicConfig,IpcMessage,IpcTopicSnapshot,IpcError,IpcBackpressure,IPC_VERSION,_safe_name


def body(message):
    return dict(version=IPC_VERSION,topic=message.topic,sequence=message.sequence,
                idempotency_key=message.idempotency_key,payload=message.payload)


class AsyncIpcBus:
    @classmethod
    async def open(cls,root,*,role,topics,**storage):
        if (not _safe_name(role) or not isinstance(topics,tuple) or not 1<=len(topics)<=32
                or len({t.name for t in topics})!=len(topics)):
            raise IpcError('bounded exact IPC role and topics required')
        self=cls();self.role=role;self.topics={t.name:t for t in topics};self.serial=asyncio.Lock()
        if not any(t.writer_role==role or role in t.consumer_roles for t in topics):raise IpcError('role outside IPC topology')
        self.lock,cancelled=await joined(asyncio.to_thread(SetLock,Path(root)/'.ipc-roles'/role))
        self.store=None
        try:
            if cancelled:raise asyncio.CancelledError
            writes=any(t.writer_role==role for t in topics)
            self.store=await EventStore.open(root,read_only=not writes,journal_key='ipc:'+role,
                journal_directory='writers/'+role+'/data',receipt_stream='ipc:'+role,**storage)
            self.meta=self.store.metadata
            async def initialize(db):
                topology=json.loads(canonical([asdict(t) for t in sorted(topics,key=lambda t:t.name)]))
                await db.execute('INSERT INTO qmt_storage.ipc_topology VALUES($1,$2) ON CONFLICT DO NOTHING',
                                 self.meta.deployment,topology)
                original=await db.fetchval('SELECT config FROM qmt_storage.ipc_topology WHERE deployment=$1 FOR UPDATE',self.meta.deployment)
                if original!=topology:raise IpcError('IPC topology changed')
                for topic in sorted(topics,key=lambda t:t.name):
                    config=json.loads(canonical(asdict(topic)))
                    await db.execute('INSERT INTO qmt_storage.ipc_topics(deployment,topic,config) VALUES($1,$2,$3) ON CONFLICT DO NOTHING',
                                     self.meta.deployment,topic.name,config)
                    row=await db.fetchrow('SELECT config FROM qmt_storage.ipc_topics WHERE deployment=$1 AND topic=$2 FOR UPDATE',
                                         self.meta.deployment,topic.name)
                    if row['config']!=config:raise IpcError('IPC topic configuration changed')
                    for consumer in topic.consumer_roles:
                        await db.execute('INSERT INTO qmt_storage.ipc_cursors(deployment,topic,consumer) VALUES($1,$2,$3) ON CONFLICT DO NOTHING',
                                         self.meta.deployment,topic.name,consumer)
                return dict(initialized=True)
            await self.meta._operation('ipc-open:'+uuid4().hex,'ipc_config',dict(topics=[asdict(t) for t in topics]),initialize)
            return self
        except BaseException:
            if self.store:await self.store.close()
            self.lock.close();raise

    def topic(self,name):
        try:return self.topics[name]
        except KeyError:raise IpcError('unknown IPC topic') from None

    async def _message(self,row):
        receipt=await self.meta.receipt_view(row['receipt_id'])
        encoded=await self.store.read_receipt(receipt);document=json.loads(encoded)
        if not isinstance(document.get('payload'),dict) or sha256(encoded).hexdigest()!=row['checksum'] or document!=dict(
            version=IPC_VERSION,topic=row['topic'],sequence=row['sequence'],idempotency_key=row['key'],payload=document.get('payload')):
            raise IpcError('durable IPC identity or checksum differs')
        return IpcMessage(row['topic'],row['sequence'],row['key'],document['payload'],row['checksum'])

    async def publish(self,topic_name,payload,*,idempotency_key):
        topic=self.topic(topic_name)
        if topic.writer_role!=self.role:raise IpcError('IPC role is not the topic writer')
        if (not isinstance(payload,dict) or not all(isinstance(k,str) for k in payload)
                or not isinstance(idempotency_key,str) or not 1<=len(idempotency_key)<=256):
            raise IpcError('finite JSON payload and bounded idempotency key required')
        encoded_payload=canonical(payload)
        if len(encoded_payload)>1024*1024:raise IpcBackpressure('IPC payload capacity')
        payload_hash=sha256(encoded_payload).hexdigest()
        async with self.serial:
            async with self.meta._admission(len(encoded_payload)):
                async with self.meta._transaction() as db:
                    old=await db.fetchrow('SELECT * FROM qmt_storage.ipc_messages WHERE deployment=$1 AND topic=$2 AND key=$3',
                                         self.meta.deployment,topic_name,idempotency_key)
                    sequence=await db.fetchval('SELECT next_sequence FROM qmt_storage.ipc_topics WHERE deployment=$1 AND topic=$2',
                                               self.meta.deployment,topic_name)
                    count=await db.fetchval('SELECT count(*) FROM qmt_storage.ipc_messages WHERE deployment=$1 AND topic=$2',
                                           self.meta.deployment,topic_name)
                if old:
                    if old['payload_sha256']!=payload_hash:raise IpcError('IPC key conflicts with another payload')
                    return await self._message(dict(old))
                if count>=topic.capacity:raise IpcBackpressure('IPC topic reached pending capacity')
                message=IpcMessage(topic_name,sequence,idempotency_key,payload,'')
                encoded=canonical(body(message));checksum=sha256(encoded).hexdigest()
                receipt=await self.store.append('ipc-ref-only:'+self.role,encoded,recovery=False)
                async def apply(db):
                    current=await db.fetchval('SELECT next_sequence FROM qmt_storage.ipc_topics WHERE deployment=$1 AND topic=$2 FOR UPDATE',
                                             self.meta.deployment,topic_name)
                    if current!=sequence:raise IpcError('IPC writer sequence changed')
                    count=await db.fetchval('SELECT count(*) FROM qmt_storage.ipc_messages WHERE deployment=$1 AND topic=$2',
                                           self.meta.deployment,topic_name)
                    if count>=topic.capacity:raise IpcBackpressure('IPC topic reached pending capacity')
                    await self.meta._receipt(db,receipt.receipt_id)
                    await db.execute('INSERT INTO qmt_storage.ipc_messages VALUES($1,$2,$3,$4,$5,$6,$7)',
                        self.meta.deployment,topic_name,sequence,idempotency_key,receipt.receipt_id,checksum,payload_hash)
                    await db.execute('UPDATE qmt_storage.ipc_topics SET next_sequence=next_sequence+1 WHERE deployment=$1 AND topic=$2',
                                     self.meta.deployment,topic_name)
                    return dict(sequence=sequence)
                await self.meta._operation('ipc-publish:'+checksum,'ipc_publish',dict(body=body(message),receipt=receipt.receipt_id),apply)
                return IpcMessage(topic_name,sequence,idempotency_key,json.loads(encoded_payload),checksum)

    async def read(self,topic_name,*,max_messages):
        async with self.serial:return await self._read(topic_name,max_messages=max_messages)

    async def _read(self,topic_name,*,max_messages):
        topic=self.topic(topic_name)
        if self.role not in topic.consumer_roles or type(max_messages) is not int or not 1<=max_messages<=1024:
            raise IpcError('bounded IPC consumer read required')
        async with self.meta._admission(512):
            async with self.meta._transaction() as db:
                acked=await db.fetchval('SELECT acked FROM qmt_storage.ipc_cursors WHERE deployment=$1 AND topic=$2 AND consumer=$3',
                                        self.meta.deployment,topic_name,self.role)
                rows=await db.fetch('SELECT * FROM qmt_storage.ipc_messages WHERE deployment=$1 AND topic=$2 AND sequence>$3 '
                                    'ORDER BY sequence LIMIT $4',self.meta.deployment,topic_name,acked,max_messages)
                next_sequence=await db.fetchval('SELECT next_sequence FROM qmt_storage.ipc_topics WHERE deployment=$1 AND topic=$2',
                                                self.meta.deployment,topic_name)
            if [r['sequence'] for r in rows]!=list(range(acked+1,acked+1+len(rows))) or not rows and acked+1<next_sequence:
                raise IpcError('IPC has a gap after the consumer cursor')
            return tuple([await self._message(dict(row)) for row in rows])

    async def acknowledge(self,message,**kwargs):return await self.acknowledge_many((message,),**kwargs)

    async def acknowledge_many(self,messages,*,operation_id=None):
        async with self.serial:return await self._acknowledge_many(messages,operation_id=operation_id)

    async def _acknowledge_many(self,messages,*,operation_id=None):
        if not messages or len(messages)>32 or len({m.topic for m in messages})!=len(messages):
            raise IpcError('IPC atomic ACK requires distinct bounded topics')
        for message in messages:
            if self.role not in self.topic(message.topic).consumer_roles:raise IpcError('IPC ACK role differs')
        async def apply(db):
            for message in sorted(messages,key=lambda m:m.topic):
                current=await db.fetchval('SELECT acked FROM qmt_storage.ipc_cursors WHERE deployment=$1 AND topic=$2 AND consumer=$3 FOR UPDATE',
                                          self.meta.deployment,message.topic,self.role)
                row=await db.fetchrow('SELECT checksum FROM qmt_storage.ipc_messages WHERE deployment=$1 AND topic=$2 AND sequence=$3',
                                      self.meta.deployment,message.topic,message.sequence)
                if (message.sequence!=current+1 or row is None or row['checksum']!=message.message_sha256
                        or sha256(canonical(body(message))).hexdigest()!=message.message_sha256):
                    raise IpcError('IPC ACK is not the next exact durable message')
                await db.execute('UPDATE qmt_storage.ipc_cursors SET acked=$4 WHERE deployment=$1 AND topic=$2 AND consumer=$3',
                                 self.meta.deployment,message.topic,self.role,message.sequence)
                removed=await db.fetch('DELETE FROM qmt_storage.ipc_messages WHERE deployment=$1 AND topic=$2 AND sequence<='
                    '(SELECT min(acked) FROM qmt_storage.ipc_cursors WHERE deployment=$1 AND topic=$2) RETURNING receipt_id',
                    self.meta.deployment,message.topic)
                await self.meta.release_payloads(db,[r['receipt_id'] for r in removed])
            return dict(acknowledged=True)
        return await self.meta._operation(operation_id or 'ipc-ack:'+uuid4().hex,'ipc_ack',
            dict(role=self.role,messages=[body(m) for m in messages]),apply)

    async def snapshots(self):
        async with self.meta._admission(512):
            async with self.meta._transaction() as db:
                rows=await db.fetch('SELECT t.topic,t.next_sequence,count(m.sequence) pending FROM qmt_storage.ipc_topics t '
                    'LEFT JOIN qmt_storage.ipc_messages m USING(deployment,topic) WHERE t.deployment=$1 '
                    'GROUP BY t.topic,t.next_sequence ORDER BY t.topic',self.meta.deployment)
                return tuple(IpcTopicSnapshot(r['topic'],r['next_sequence'],r['pending'],self.topic(r['topic']).capacity) for r in rows)

    async def close(self):
        try:await self.store.close()
        finally:self.lock.close()
