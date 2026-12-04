"""Server-owned async PostgreSQL metadata. Payload I/O stays outside transactions.

This is a persistence service port, not a public SQL API. Only the service owns
credentials and supplies receipt/object verifiers. Mutation IDs are durable and
must survive an uncertain reply. Reconciliation NEVER grants a send permit.
"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import re
from typing import Any, AsyncContextManager, Awaitable, Callable, Protocol

import asyncpg
from contextvars import ContextVar
from .catalog import Catalog
from .l1_catalog import L1Catalog
from .lifecycle import Lifecycle

_PIN_COMMITS=ContextVar('qmt_pin_commit_boundaries',default=())


class StorageError(RuntimeError):
    pass


class Conflict(StorageError):
    pass


class Backpressure(StorageError):
    pass


class Unavailable(StorageError):
    pass


class CommitUnknown(Unavailable):
    """Reconcile the SAME operation; never assume rollback or resend."""


def canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=True, allow_nan=False).encode('ascii')


def name(value: str) -> str:
    if not isinstance(value, str) or not value or len(value.encode('utf8')) > 256 or '\0' in value:
        raise ValueError('invalid bounded identity')
    return value


def integer(value: int, low=0, high=2**63-1) -> int:
    if type(value) is not int or not low <= value <= high:
        raise ValueError('integer out of bounds')
    return value


def digest(value: str) -> bytes:
    if not isinstance(value, str) or not re.fullmatch('[0-9a-f]{64}', value):
        raise ValueError('canonical SHA256 required')
    return bytes.fromhex(value)


@dataclass(frozen=True)
class Receipt:
    receipt_id: str
    stream: str
    epoch: int
    first_seq: int
    last_seq: int
    payload_sha256: str
    payload_bytes: int
    location: dict
    durability: str

    def validate(self):
        name(self.receipt_id); name(self.stream)
        integer(self.epoch, 1); integer(self.first_seq, 1)
        integer(self.last_seq, self.first_seq); integer(self.payload_bytes, 0, 16*1024*1024)
        digest(self.payload_sha256)
        if self.durability not in {'local_durable', 'replicated_committed', 'shared_durable'}:
            raise ValueError('invalid durability')
        if not isinstance(self.location, dict) or len(canonical(self.location)) > 8192:
            raise ValueError('invalid receipt location')


class ReceiptVerifier(Protocol):
    # Pins remain held through PostgreSQL COMMIT. A body supplied by a business
    # worker is not proof; this adapter must inspect the storage owner's ledger.
    def pin(self, handle: str) -> AsyncContextManager[Receipt]: ...


class ObjectVerifier(Protocol):
    def pin(self, reference: dict, batch: dict) -> AsyncContextManager[dict]: ...


class ProjectionVerifier(Protocol):
    def pin(self, generation: str, batch: dict) -> AsyncContextManager[dict]: ...


@dataclass(frozen=True)
class Policy:
    mode: str = 'standalone'
    synchronous_standbys: str = ''
    timeout_seconds: float = 5.0
    startup_timeout_seconds: float = 30.0
    max_inflight: int = 64
    max_request_bytes: int = 16*1024*1024
    max_inflight_bytes: int = 32*1024*1024
    pool_size: int = 4

    def validate(self):
        if self.mode not in {'standalone', 'cluster'}:
            raise ValueError('explicit storage mode required')
        if self.mode == 'cluster' and not self.synchronous_standbys.strip():
            raise ValueError('cluster synchronous standby policy required')
        if not 0.05 <= self.timeout_seconds <= 60:
            raise ValueError('bounded timeout required')
        if not self.timeout_seconds <= self.startup_timeout_seconds <= 60:
            raise ValueError('bounded startup timeout required')
        integer(self.max_inflight, 1, 4096); integer(self.pool_size, 1, 32)
        integer(self.max_request_bytes, 1, 16*1024*1024)
        integer(self.max_inflight_bytes, self.max_request_bytes, 64*1024*1024)


@dataclass(frozen=True)
class DecisionKey:
    trading_date: str
    symbol: str
    period: str
    label_ns: int

    def validate(self):
        if date.fromisoformat(self.trading_date).isoformat() != self.trading_date:
            raise ValueError('canonical trading date required')
        name(self.symbol)  # Preserve the reference gate's nonempty symbol contract.
        if self.period not in {'1m', '5m', '15m', '30m', '60m'}:
            raise ValueError('invalid period')
        integer(self.label_ns, 1)


@dataclass(frozen=True)
class Result:
    value: Any
    replayed: bool


class Metadata(Catalog,L1Catalog,Lifecycle):
    def __init__(self, pool, deployment, epoch, profile_sha256, policy, receipts,
                 *, fence=None, fault=None, objects=None, projection=None):
        self.pool = pool
        self.deployment = name(deployment)
        self.epoch = integer(epoch, 1)
        self.profile = digest(profile_sha256)
        self.policy = policy
        self.receipts = receipts
        self.objects = objects
        self.projection = projection
        self.fence = fence
        self.fault = fault
        self._loop = asyncio.get_running_loop()
        self._inflight = self._bytes = 0
        self._ticket_holders = set()
        self._closed = False

    @classmethod
    async def open(cls, dsn, deployment, epoch, profile_sha256, *, receipts,
                   policy=Policy(), fence=None, objects=None, projection=None, fault=None):
        policy.validate()
        name(deployment); integer(epoch, 1); digest(profile_sha256)
        if receipts is None or (policy.mode == 'cluster' and fence is None):
            raise ValueError('trusted receipt verifier and cluster fence required')
        if policy.mode == 'cluster':
            from .fence import ClusterFence
            if not isinstance(fence, ClusterFence):
                raise ValueError('cluster requires the backend-enforced effect fence')

        async def init(db):
            for kind in ('json', 'jsonb'):
                await db.set_type_codec(kind, schema='pg_catalog', encoder=lambda v: canonical(v).decode(),
                                        decoder=json.loads, format='text')

        try:
            pool = await asyncpg.create_pool(dsn, min_size=policy.pool_size, max_size=policy.pool_size, init=init,
                                            timeout=policy.startup_timeout_seconds, command_timeout=policy.startup_timeout_seconds)
        except (asyncpg.PostgresError, OSError, TimeoutError) as exc:
            raise Unavailable('PostgreSQL initialization connection unavailable') from exc
        self = cls(pool, deployment, epoch, profile_sha256, policy, receipts,
                   fence=fence, objects=objects, projection=projection, fault=fault)
        try:
            # Startup management only, before SourceReady. Runtime methods never read files.
            schema = Path(__file__).with_name('schema.sql').read_text(encoding='utf8')
            async with self._transaction(startup=True) as db:
                await db.execute("SELECT pg_advisory_xact_lock(290014236)")
                await db.execute(schema, timeout=policy.startup_timeout_seconds)
                await db.execute('INSERT INTO qmt_storage.deployments(deployment,format_version,profile_sha256,epoch) VALUES($1,1,$2,$3) ON CONFLICT DO NOTHING',
                                 deployment, self.profile, epoch)
                row = await db.fetchrow('SELECT * FROM qmt_storage.deployments WHERE deployment=$1 FOR UPDATE', deployment)
                if row['epoch'] != epoch or row['profile_sha256'] != self.profile:
                    raise Conflict('deployment epoch/profile differs; explicit fenced migration required')
                if row['maintenance']:raise Unavailable('deployment is fenced for maintenance')
                await db.execute('INSERT INTO qmt_storage.publication_clock VALUES($1,0) ON CONFLICT DO NOTHING', deployment)
            return self
        except BaseException:
            await pool.close()
            raise

    async def close(self):
        self._closed = True
        # No new work is admitted. Caller must stop sources first; drain is bounded.
        try:
            await asyncio.wait_for(self.pool.close(), self.policy.timeout_seconds)
        except TimeoutError:
            self.pool.terminate()
            raise Unavailable('metadata shutdown did not drain') from None

    @asynccontextmanager
    async def _transaction(self, *, startup=False):
        commit_started = False
        timeout = self.policy.startup_timeout_seconds if startup else self.policy.timeout_seconds
        warnings = []

        def notice(connection, message):
            warnings.append(message.sqlstate)

        try:
            async with asyncio.timeout(timeout):
                async with self.pool.acquire() as db:
                    db.add_log_listener(notice)
                    tx = db.transaction()
                    started = False
                    try:
                        await tx.start()
                        started = True
                        cfg = await db.fetchrow("SELECT current_setting('fsync') fsync, pg_is_in_recovery() recovery, "
                                                "current_setting('synchronous_standby_names') standbys")
                        if cfg['fsync'] != 'on' or cfg['recovery']:
                            raise Unavailable('writable fsync-enabled primary required')
                        if self.policy.mode == 'cluster' and cfg['standbys'] != self.policy.synchronous_standbys:
                            raise Unavailable('synchronous replica policy differs; no local fallback')
                        await db.execute("SELECT set_config('synchronous_commit',$1,true)",
                                         'remote_apply' if self.policy.mode == 'cluster' else 'on')
                        await db.execute("SELECT set_config('statement_timeout',$1,true)",
                                         str(int(timeout * 1000)))
                        if not startup:
                            # One short metadata transaction per deployment at a time. This
                            # serializes decisions, exact-version ACK, snapshots and GC. No
                            # Journal/Parquet/CH I/O is allowed inside this lock.
                            row = await db.fetchrow('SELECT epoch,profile_sha256,maintenance FROM qmt_storage.deployments '
                                                    'WHERE deployment=$1 FOR UPDATE', self.deployment)
                            if row is None or row['epoch'] != self.epoch or row['profile_sha256'] != self.profile:
                                raise Conflict('stale metadata owner epoch/profile')
                            if row['maintenance']:raise Unavailable('deployment is fenced for maintenance')
                        if self.fence is not None:
                            await self.fence(db)
                        yield db
                        commit_started = True
                        for tracker in _PIN_COMMITS.get():tracker['started']=True
                        await tx.commit()
                        await asyncio.sleep(0)  # Deliver queued PostgreSQL log notices before accepting COMMIT.
                        if '57014' in warnings:
                            raise CommitUnknown('synchronous COMMIT acknowledgement uncertain')
                    except BaseException:
                        if not started:
                            # BEGIN may have reached PostgreSQL before cancellation.
                            # Discard this connection; never return a half-started
                            # transaction or its log listener to the pool.
                            db.terminate()
                        elif not commit_started:
                            try:
                                await tx.rollback()
                            except (asyncpg.PostgresError, asyncpg.InterfaceError, ConnectionError, TimeoutError):
                                pass
                        raise
                    finally:
                        if not db.is_closed():
                            db.remove_log_listener(notice)
        except (asyncpg.PostgresError, asyncpg.InterfaceError, ConnectionError, TimeoutError, asyncio.CancelledError) as exc:
            if commit_started:
                raise CommitUnknown('COMMIT result unknown; reconcile original operation') from exc
            if isinstance(exc, asyncio.CancelledError):
                raise
            raise Unavailable('PostgreSQL transaction not confirmed') from exc

    @asynccontextmanager
    async def _admission(self, size):
        if self._closed or asyncio.get_running_loop() is not self._loop:
            raise Unavailable('metadata port closed or used on a different event loop')
        if size > self.policy.max_request_bytes:
            raise ValueError('request byte limit')
        task = asyncio.current_task()
        nested = task in self._ticket_holders
        if (not nested and self._inflight >= self.policy.max_inflight) or self._bytes+size > self.policy.max_inflight_bytes:
            raise Backpressure('metadata request/byte capacity exhausted')
        if not nested:
            self._ticket_holders.add(task)
            self._inflight += 1
        self._bytes += size
        try:
            yield
        finally:
            self._bytes -= size
            if not nested:
                self._inflight -= 1
                self._ticket_holders.remove(task)

    @asynccontextmanager
    async def _pin(self, verifier, *args):
        # Reserve capacity before a slow Journal/object/replica verifier. Nested
        # metadata work shares the same caller's item ticket, but accounts bytes.
        async with self._admission(16384):
            tracker={'started':False}
            token=_PIN_COMMITS.set(_PIN_COMMITS.get()+(tracker,))
            try:
                async with asyncio.timeout(self.policy.timeout_seconds):
                    async with verifier.pin(*args) as proof:
                        yield proof
            except (TimeoutError, asyncio.CancelledError) as exc:
                if tracker['started']:
                    raise CommitUnknown('proof lease ended after operation started; reconcile original identity') from exc
                if isinstance(exc, asyncio.CancelledError):
                    raise
                raise Unavailable('payload verification or pre-COMMIT lease deadline') from exc
            finally:_PIN_COMMITS.reset(token)

    async def _operation(self, op_id, kind, body, apply):
        name(op_id)
        encoded = canonical({'kind': kind, 'body': body})
        request_hash = sha256(encoded).digest()
        async with self._admission(len(encoded)):
            async with self._transaction() as db:
                old = await db.fetchrow('SELECT kind,request_sha256,result FROM qmt_storage.operations '
                                        'WHERE deployment=$1 AND op_id=$2', self.deployment, op_id)
                if old is not None:
                    if old['kind'] != kind or old['request_sha256'] != request_hash:
                        raise Conflict('operation identity reused with different request')
                    value = old['result']
                    # A new WAL commit also re-confirms an earlier uncertain remote commit.
                    await db.execute('UPDATE qmt_storage.operations SET result=result WHERE deployment=$1 AND op_id=$2',
                                     self.deployment, op_id)
                else:
                    value = await apply(db)
                    await db.execute('INSERT INTO qmt_storage.operations VALUES($1,$2,$3,$4,$5)',
                                     self.deployment, op_id, kind, request_hash, value)
                if self.fault:
                    await self.fault('before_commit', db, op_id)
            if self.fault:
                try:
                    await self.fault('after_commit', None, op_id)
                except BaseException as exc:
                    raise CommitUnknown('committed operation reply lost; reconcile original operation') from exc
            return Result(value, old is not None)

    async def reconcile(self, op_id):
        name(op_id)
        async with self._admission(len(op_id.encode())):
            async with self._transaction() as db:
                row = await db.fetchrow('UPDATE qmt_storage.operations SET result=result WHERE deployment=$1 AND op_id=$2 '
                                        'RETURNING kind,result', self.deployment, op_id)
                if row is None:
                    return None
                # Reservations are evidence of used keys, never transferable send permits.
                value = row['result']
                if row['kind'] == 'reserve':
                    value = {'used': value['won'], 'won': [False]*len(value['won'])}
                return Result(value, True)

    async def register_receipt(self, op_id, handle):
        name(handle)
        async with self._pin(self.receipts, handle) as receipt:
            receipt.validate()
            if receipt.epoch != self.epoch:
                raise Conflict('receipt from another epoch')
            if self.policy.mode == 'cluster' and receipt.durability == 'local_durable':
                raise Conflict('cluster reference requires failover-accessible durable payload')

            async def apply(db):
                await self.guard_receipt_location(db,receipt.location)
                old = await db.fetchrow('SELECT * FROM qmt_storage.receipts WHERE deployment=$1 AND receipt_id=$2',
                                        self.deployment, receipt.receipt_id)
                body = asdict(receipt)
                if old:
                    actual = dict(old); actual.pop('deployment'); actual.pop('released',None); actual['payload_sha256'] = actual['payload_sha256'].hex()
                    if actual != body:
                        raise Conflict('receipt identity content differs')
                else:
                    await db.execute('INSERT INTO qmt_storage.receipts '
                                     '(deployment,receipt_id,stream,epoch,first_seq,last_seq,payload_sha256,location,durability,payload_bytes) '
                                     'VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)', self.deployment, receipt.receipt_id,
                                     receipt.stream, receipt.epoch, receipt.first_seq, receipt.last_seq,
                                     digest(receipt.payload_sha256), receipt.location, receipt.durability, receipt.payload_bytes)
                return {'receipt_id': receipt.receipt_id}
            return await self._operation(op_id, 'receipt', asdict(receipt), apply)

    async def _receipt(self, db, receipt_id):
        row = await db.fetchrow('SELECT * FROM qmt_storage.receipts WHERE deployment=$1 AND receipt_id=$2',
                                self.deployment, name(receipt_id))
        if row is None:
            raise Conflict('verified durable receipt required')
        if row['released']:raise Conflict('released payload cannot acquire new references')
        await self.guard_receipt_location(db,row['location'])
        retired = await db.fetchval('SELECT 1 FROM qmt_storage.manifest WHERE deployment=$1 AND receipt_id=$2 AND retired LIMIT 1',
                                    self.deployment, receipt_id)
        if retired:
            raise Conflict('retired payload cannot acquire new recovery references')
        return row

    async def reserve(self, op_id, keys, receipt_id, payload_sha256):
        keys = tuple(keys)
        if not 1 <= len(keys) <= 5:
            raise ValueError('reservation batch must contain 1..5 keys')
        for key in keys:
            key.validate()
        if len(set(keys)) != len(keys) or len({k.trading_date for k in keys}) != 1:
            raise ValueError('duplicate reservation identity or mixed session day')
        hashed = digest(payload_sha256)

        async def apply(db):
            await self._receipt(db, receipt_id)
            await db.execute('SELECT pg_advisory_xact_lock(hashtextextended($1,30))',self.deployment+':'+keys[0].trading_date)
            limit=await db.fetchrow('SELECT * FROM qmt_storage.publication_limits WHERE deployment=$1 AND trading_date=$2 FOR UPDATE',
                                   self.deployment,date.fromisoformat(keys[0].trading_date))
            won = []
            for key in keys:
                row = await db.fetchval('INSERT INTO qmt_storage.decisions VALUES($1,$2,$3,$4,$5,$6,$7,$8) '
                                        'ON CONFLICT DO NOTHING RETURNING 1', self.deployment,
                                        date.fromisoformat(key.trading_date), key.symbol, key.period, key.label_ns,
                                        op_id, receipt_id, hashed)
                won.append(bool(row))
            if limit:
                if limit['used']+sum(won)>limit['max_entries']:raise Backpressure('publication key capacity')
                await db.execute('UPDATE qmt_storage.publication_limits SET used=used+$3 WHERE deployment=$1 AND trading_date=$2',
                                 self.deployment,date.fromisoformat(keys[0].trading_date),sum(won))
            await self.release_payloads(db,[receipt_id])
            return {'won': won}
        result = await self._operation(op_id, 'reserve', {'keys': [asdict(k) for k in keys],
                                       'receipt': receipt_id, 'sha256': payload_sha256}, apply)
        # Repeating an operation is recovery, including an application-lost ACK.
        return Result({'won': [False]*len(keys)} if result.replayed else result.value, result.replayed)

    async def state_batch(self, op_id, namespace, entries):
        name(namespace)
        if not 1 <= len(entries) <= 1024:
            raise ValueError('state batch bound')
        prepared = []
        size = 0
        for key, revision, payload in entries:
            name(key); integer(revision)
            if not isinstance(payload, bytes):
                raise ValueError('exact encoded bytes required')
            size += len(payload)*2+len(key.encode('utf8'))+64
            if len(payload) > 1024*1024 or size > self.policy.max_request_bytes-1024:
                raise ValueError('state value or batch byte budget exceeded')
            prepared.append((key, revision, payload, sha256(payload).digest()))
        if len({v[0] for v in prepared}) != len(prepared):
            raise ValueError('duplicate state key')

        async def apply(db):
            for key, revision, payload, hashed in prepared:
                old = await db.fetchrow('SELECT revision,payload_sha256 FROM qmt_storage.session_state '
                                        'WHERE deployment=$1 AND namespace=$2 AND key=$3', self.deployment, namespace, key)
                if old and (old['revision'] > revision or (old['revision'] == revision and old['payload_sha256'] != hashed)):
                    raise Conflict('state revision regression or content conflict')
                await db.execute('INSERT INTO qmt_storage.session_state VALUES($1,$2,$3,$4,$5,$6) '
                                 'ON CONFLICT(deployment,namespace,key) DO UPDATE SET '
                                 'revision=excluded.revision,payload=excluded.payload,payload_sha256=excluded.payload_sha256',
                                 self.deployment, namespace, key, revision, payload, hashed)
            return {'updated': len(prepared)}
        # Payload hex accounts for actual input memory in the bounded admission.
        return await self._operation(op_id, 'state', {'namespace': namespace,
                                     'entries': [(k,r,p.hex()) for k,r,p,h in prepared]}, apply)

    async def state_page(self, namespace, *, after='', limit=100):
        name(namespace); integer(limit, 1, 1024)
        async with self._admission(512):
            async with self._transaction() as db:
                rows = await db.fetch('WITH page AS (SELECT key,revision,payload,payload_sha256, '
                                      'sum(octet_length(payload)) OVER(ORDER BY key) bytes FROM qmt_storage.session_state '
                                      'WHERE deployment=$1 AND namespace=$2 AND key>$3 ORDER BY key LIMIT $4) '
                                      'SELECT key,revision,payload,payload_sha256 FROM page WHERE bytes<=16777216',
                                      self.deployment, namespace, after, limit)
                if any(sha256(r['payload']).digest() != r['payload_sha256'] for r in rows):
                    raise Conflict('state payload checksum differs')
                return [dict(r) for r in rows]

    async def put_outbox(self, op_id, namespace, key, revision, receipt_id, metadata):
        name(namespace); name(key); integer(revision)
        if len(canonical(metadata)) > 64*1024:
            raise ValueError('outbox metadata bound')

        async def apply(db):
            receipt = await self._receipt(db, receipt_id)
            old = await db.fetchrow('SELECT * FROM qmt_storage.outbox WHERE deployment=$1 AND namespace=$2 AND key=$3',
                                    self.deployment, namespace, key)
            head = await db.fetchrow('SELECT * FROM qmt_storage.outbox_heads WHERE deployment=$1 AND namespace=$2 AND key=$3',
                                     self.deployment, namespace, key)
            if head and (revision < head['revision'] or (revision == head['revision'] and
                        (receipt_id != head['receipt_id'] or metadata != head['metadata']))):
                raise Conflict('outbox acknowledged version regression or content conflict')
            if head and revision == head['revision'] and old is None:
                return {'revision': revision, 'sha256': receipt['payload_sha256'].hex(), 'already_acknowledged': True}
            if old and (revision < old['revision'] or (revision == old['revision'] and
                       (receipt_id != old['receipt_id'] or old['metadata'] != metadata))):
                raise Conflict('outbox revision regression or content conflict')
            budget = await db.fetchrow('SELECT count(*) items,coalesce(sum(r.payload_bytes),0) bytes '
                                       'FROM qmt_storage.outbox o JOIN qmt_storage.receipts r USING(deployment,receipt_id) '
                                       'WHERE o.deployment=$1 AND o.namespace=$2 AND o.key<>$3',
                                       self.deployment, namespace, key)
            if budget['items'] >= 8192 or budget['bytes']+receipt['payload_bytes'] > 32*1024*1024:
                raise Backpressure('outbox capacity exhausted')
            if receipt['payload_bytes'] > 1024*1024:
                raise ValueError('outbox payload exceeds reference 1 MiB bound')
            await db.execute('INSERT INTO qmt_storage.outbox_heads VALUES($1,$2,$3,$4,$5,$6) '
                             'ON CONFLICT(deployment,namespace,key) DO UPDATE SET '
                             'revision=excluded.revision,receipt_id=excluded.receipt_id,metadata=excluded.metadata',
                             self.deployment, namespace, key, revision, receipt_id, metadata)
            await db.execute('INSERT INTO qmt_storage.outbox VALUES($1,$2,$3,$4,$5,$6,$7) '
                             'ON CONFLICT(deployment,namespace,key) DO UPDATE SET '
                             'revision=excluded.revision,receipt_id=excluded.receipt_id,'
                             'payload_sha256=excluded.payload_sha256,metadata=excluded.metadata',
                             self.deployment, namespace, key, revision, receipt_id, receipt['payload_sha256'], metadata)
            return {'revision': revision, 'sha256': receipt['payload_sha256'].hex()}
        return await self._operation(op_id, 'outbox_put', dict(namespace=namespace,key=key,revision=revision,
                                                             receipt=receipt_id,metadata=metadata), apply)

    async def ack_outbox(self, op_id, namespace, key, revision, payload_sha256):
        name(namespace); name(key); integer(revision); hashed = digest(payload_sha256)

        async def apply(db):
            deleted = await db.fetchval('DELETE FROM qmt_storage.outbox WHERE deployment=$1 AND namespace=$2 AND key=$3 '
                                       'AND revision=$4 AND payload_sha256=$5 RETURNING 1',
                                       self.deployment, namespace, key, revision, hashed)
            return {'deleted': bool(deleted)}
        return await self._operation(op_id, 'outbox_ack', dict(namespace=namespace,key=key,revision=revision,
                                                             sha256=payload_sha256), apply)

    async def outbox_page(self, namespace, *, after='', limit=100):
        name(namespace); integer(limit, 1, 1024)
        async with self._admission(512):
            async with self._transaction() as db:
                return [dict(r) for r in await db.fetch('WITH page AS (SELECT *, '
                    'sum(pg_column_size(metadata)+1024) OVER(ORDER BY key) page_bytes FROM qmt_storage.outbox '
                    'WHERE deployment=$1 AND namespace=$2 AND key>$3 ORDER BY key LIMIT $4) '
                    'SELECT * FROM page WHERE page_bytes<=16777216', self.deployment, namespace, after, limit)]

    async def task_page(self, kind, *, after='', limit=100):
        name(kind); integer(limit, 1, 1024)
        async with self._admission(512):
            async with self._transaction() as db:
                rows = await db.fetch('WITH page AS (SELECT *,sum(pg_column_size(payload)+1024) OVER(ORDER BY key) '
                    'page_bytes FROM qmt_storage.tasks WHERE deployment=$1 AND kind=$2 AND key>$3 ORDER BY key LIMIT $4) '
                    'SELECT * FROM page WHERE page_bytes<=16777216', self.deployment, kind, after, limit)
                if any(sha256(canonical(r['payload'])).digest() != r['payload_sha256'] for r in rows):
                    raise Conflict('task payload checksum differs')
                return [dict(r) for r in rows]

    async def task(self, op_id, kind, key, version, status, payload):
        name(kind); name(key); integer(version)
        if status not in {'PLANNED','APPLIED','CONFIRMED','FAILED'} or len(canonical(payload)) > 256*1024:
            raise ValueError('invalid bounded task')
        hashed = sha256(canonical(payload)).digest()

        async def apply(db):
            old = await db.fetchrow('SELECT * FROM qmt_storage.tasks WHERE deployment=$1 AND kind=$2 AND key=$3',
                                    self.deployment, kind, key)
            allowed = {'PLANNED': {'PLANNED','APPLIED','FAILED'}, 'APPLIED': {'APPLIED','CONFIRMED','FAILED'},
                       'CONFIRMED': {'CONFIRMED'}, 'FAILED': {'FAILED'}}
            if old and (version < old['version'] or (version == old['version'] and
                        (hashed != old['payload_sha256'] or status not in allowed[old['status']]))):
                raise Conflict('task stale version, changed payload or invalid transition')
            if (not old or version > old['version']) and status != 'PLANNED':
                raise Conflict('new task version must begin PLANNED')
            await db.execute('INSERT INTO qmt_storage.tasks VALUES($1,$2,$3,$4,$5,$6,$7) '
                             'ON CONFLICT(deployment,kind,key) DO UPDATE SET version=excluded.version,'
                             'payload=excluded.payload,status=excluded.status,payload_sha256=excluded.payload_sha256',
                             self.deployment, kind, key, version, payload, status, hashed)
            return {'version': version, 'status': status}
        return await self._operation(op_id, 'task', dict(kind=kind,key=key,version=version,status=status,payload=payload), apply)
