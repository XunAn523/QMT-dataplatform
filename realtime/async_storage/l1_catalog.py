"""L1 metadata transactions; no payload filesystem work under PostgreSQL locks."""
from hashlib import sha256


class L1Catalog:
    async def session_reset(self,op_id,namespace,*,cleaned,day):
        from .metadata import name,canonical
        name(namespace)
        if namespace!='session:l1:'+day or type(cleaned) is not bool:raise ValueError('explicit L1 session cleanup required')
        async def apply(db):
            released=[]
            await db.execute("DELETE FROM qmt_storage.session_state WHERE deployment=$1 AND namespace=$2 AND key<>'identity'",
                self.deployment,namespace)
            released+=await db.fetch('DELETE FROM qmt_storage.outbox WHERE deployment=$1 AND namespace=$2 RETURNING receipt_id',self.deployment,namespace)
            await db.execute('DELETE FROM qmt_storage.outbox_heads WHERE deployment=$1 AND namespace=$2',self.deployment,namespace)
            # A joined, explicit day/preopen cleanup is the reference gate's
            # retirement boundary. Live publication never invokes this API.
            from datetime import date
            released+=await db.fetch('DELETE FROM qmt_storage.decisions WHERE deployment=$1 AND trading_date=$2 RETURNING receipt_id',self.deployment,date.fromisoformat(day))
            await db.execute('UPDATE qmt_storage.publication_limits SET used=0 WHERE deployment=$1 AND trading_date=$2',self.deployment,date.fromisoformat(day))
            released+=await db.fetch('DELETE FROM qmt_storage.event_log WHERE deployment=$1 AND namespace=ANY($2) RETURNING receipt_id',
                self.deployment,['outbox:'+day,'decisions:'+day])
            await self.release_payloads(db,[r['receipt_id'] for r in released])
            if cleaned:
                payload=canonical(True)
                await db.execute('INSERT INTO qmt_storage.session_state VALUES($1,$2,$3,$4,$5,$6)',
                    self.deployment,namespace,'cleaned',1,payload,sha256(payload).digest())
            return dict(cleaned=cleaned)
        return await self._operation(op_id,'session_reset',dict(namespace=namespace,cleaned=cleaned,day=day),apply)

    async def l1_inventory(self):
        from .metadata import Backpressure
        async with self._admission(512):
            async with self._transaction() as db:
                sessions=await db.fetch('SELECT DISTINCT namespace FROM qmt_storage.session_state WHERE deployment=$1 '
                    "AND namespace LIKE 'session:l1:%' ORDER BY namespace LIMIT 33",self.deployment)
                logs=await db.fetch('SELECT namespace FROM qmt_storage.event_heads WHERE deployment=$1 '
                    "AND namespace LIKE 'wal:%' ORDER BY namespace LIMIT 129",self.deployment)
                if len(sessions)>32 or len(logs)>128:raise Backpressure('L1 cleanup inventory budget')
                return dict(sessions=[r['namespace'] for r in sessions],wals=[r['namespace'] for r in logs])

    async def event_page(self, namespace, *, after=0, limit=128):
        from .metadata import name,integer
        name(namespace);integer(after);integer(limit,1,1024)
        async with self._admission(512):
            async with self._transaction() as db:
                return [dict(r) for r in await db.fetch('SELECT e.*,r.location,r.payload_bytes,r.payload_sha256 '
                    'FROM qmt_storage.event_log e JOIN qmt_storage.receipts r USING(deployment,receipt_id) '
                    'WHERE e.deployment=$1 AND e.namespace=$2 AND e.revision>$3 ORDER BY e.revision LIMIT $4',
                    self.deployment,namespace,after,limit)]

    async def event_head(self, namespace):
        from .metadata import name
        name(namespace)
        async with self._admission(512):
            async with self._transaction() as db:
                row=await db.fetchrow('SELECT revision,checksum FROM qmt_storage.event_heads WHERE deployment=$1 AND namespace=$2',
                    self.deployment,namespace)
                return dict(row) if row else dict(revision=0,checksum=bytes(32))

    async def append_event(self, op_id, namespace, revision, previous, receipt_id):
        from .metadata import name,integer,digest,Conflict
        name(namespace);integer(revision,1);prior=digest(previous)
        async def apply(db):
            receipt=await self._receipt(db,receipt_id)
            head=await db.fetchrow('SELECT revision,checksum FROM qmt_storage.event_heads WHERE deployment=$1 AND namespace=$2',
                self.deployment,namespace)
            if (revision,prior)!=((head['revision'] if head else 0)+1,head['checksum'] if head else bytes(32)):
                raise Conflict('L1 namespace head differs; no automatic merge or replay')
            checksum=sha256(prior+receipt['payload_sha256']).digest()
            await db.execute('INSERT INTO qmt_storage.event_log VALUES($1,$2,$3,$4,$5,$6)',
                self.deployment,namespace,revision,receipt_id,prior,checksum)
            await db.execute('INSERT INTO qmt_storage.event_heads VALUES($1,$2,$3,$4) '
                'ON CONFLICT(deployment,namespace) DO UPDATE SET revision=excluded.revision,checksum=excluded.checksum',
                self.deployment,namespace,revision,checksum)
            return dict(revision=revision,checksum=checksum.hex())
        return await self._operation(op_id,'event_append',dict(namespace=namespace,revision=revision,
            previous=previous,receipt=receipt_id),apply)

    async def session_commit(self, op_id, namespace, entries, puts, acks):
        """Original state/outbox batch is atomic, separate from reserve()."""
        from .metadata import name,integer,digest,canonical,Conflict,Backpressure
        name(namespace)
        if not entries and not puts and not acks:raise ValueError('empty session transaction')
        if len(entries)+len(puts)+len(acks)>8192:raise Backpressure('session mutation item budget')
        for key,rev,payload in entries:
            name(key);integer(rev,1)
            if not isinstance(payload,bytes) or len(payload)>1024*1024:raise ValueError('state value bound')
        if len({r[0] for r in entries})!=len(entries):raise ValueError('duplicate state mutation')
        for key,rev,rid,meta in puts:
            name(key);integer(rev,1);name(rid)
            if len(canonical(meta))>16384:raise ValueError('outbox metadata bound')
        for key,rev,checksum in acks:name(key);integer(rev,1);digest(checksum)
        async def apply(db):
            released=[]
            for key,rev,payload in entries:
                hashed=sha256(payload).digest()
                old=await db.fetchrow('SELECT revision,payload_sha256 FROM qmt_storage.session_state '
                    'WHERE deployment=$1 AND namespace=$2 AND key=$3',self.deployment,namespace,key)
                if old and (rev<old['revision'] or rev==old['revision'] and hashed!=old['payload_sha256']):
                    raise Conflict('stale or conflicting state revision')
                await db.execute('INSERT INTO qmt_storage.session_state VALUES($1,$2,$3,$4,$5,$6) '
                    'ON CONFLICT(deployment,namespace,key) DO UPDATE SET revision=excluded.revision,'
                    'payload=excluded.payload,payload_sha256=excluded.payload_sha256',self.deployment,namespace,key,rev,payload,hashed)
            for key,rev,rid,meta in puts:
                receipt=await self._receipt(db,rid)
                if receipt['payload_bytes']>1024*1024:raise Backpressure('outbox value bound')
                head=await db.fetchrow('SELECT * FROM qmt_storage.outbox_heads '
                    'WHERE deployment=$1 AND namespace=$2 AND key=$3',self.deployment,namespace,key)
                if head and (rev<head['revision'] or rev==head['revision'] and (rid!=head['receipt_id'] or meta!=head['metadata'])):
                    raise Conflict('outbox head regression/conflict')
                if head and rev==head['revision']:continue # includes previously acknowledged version
                if head:released.append(head['receipt_id'])
                await db.execute('INSERT INTO qmt_storage.outbox_heads VALUES($1,$2,$3,$4,$5,$6) '
                    'ON CONFLICT(deployment,namespace,key) DO UPDATE SET revision=excluded.revision,'
                    'receipt_id=excluded.receipt_id,metadata=excluded.metadata',self.deployment,namespace,key,rev,rid,meta)
                await db.execute('INSERT INTO qmt_storage.outbox VALUES($1,$2,$3,$4,$5,$6,$7) '
                    'ON CONFLICT(deployment,namespace,key) DO UPDATE SET revision=excluded.revision,'
                    'receipt_id=excluded.receipt_id,payload_sha256=excluded.payload_sha256,metadata=excluded.metadata',
                    self.deployment,namespace,key,rev,rid,receipt['payload_sha256'],meta)
            for key,rev,checksum in acks:
                removed=await db.fetch('DELETE FROM qmt_storage.outbox WHERE deployment=$1 AND namespace=$2 AND key=$3 '
                    'AND revision=$4 AND payload_sha256=$5 RETURNING receipt_id',self.deployment,namespace,key,rev,digest(checksum))
                released.extend(r['receipt_id'] for r in removed)
            await self.release_payloads(db,released)
            size=await db.fetchrow('SELECT count(*) n,coalesce(sum(r.payload_bytes),0) bytes FROM qmt_storage.outbox o '
                'JOIN qmt_storage.receipts r USING(deployment,receipt_id) WHERE o.deployment=$1 AND o.namespace=$2',self.deployment,namespace)
            if size['n']>8192 or size['bytes']>32*1024*1024:raise Backpressure('session outbox budget')
            state_bytes=await db.fetchval('SELECT coalesce(sum(octet_length(payload)),0) FROM qmt_storage.session_state '
                'WHERE deployment=$1 AND namespace=$2',self.deployment,namespace)
            if state_bytes>64*1024*1024:raise Backpressure('session state byte budget')
            return dict(entries=len(entries),puts=len(puts),acks=len(acks))
        return await self._operation(op_id,'session_commit',dict(namespace=namespace,
            entries=[(k,v,b.hex()) for k,v,b in entries],puts=puts,acks=acks),apply)
