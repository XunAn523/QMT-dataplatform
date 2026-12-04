"""PostgreSQL authority for bounded Journal generations and recovery roots."""
from uuid import uuid4


class Lifecycle:
    async def journal_generation(self, key, base, *, maximum=8):
        from .metadata import name, integer, Backpressure
        name(key); name(base); integer(maximum, 2, 256)
        async def apply(db):
            await db.execute('SELECT pg_advisory_xact_lock(hashtextextended($1,17))', self.deployment+':'+key)
            rows = await db.fetch('SELECT * FROM qmt_storage.journals WHERE deployment=$1 AND journal=$2 '
                                  'AND status<>\'COLLECTED\' ORDER BY generation', self.deployment, key)
            active = [dict(r) for r in rows if r['status']=='ACTIVE']
            if active: return active[0]
            if len(rows)>=maximum: raise Backpressure('retained Journal generation quota; release recovery roots first')
            generation = await db.fetchval('SELECT coalesce(max(generation),-1)+1 FROM qmt_storage.journals '
                                          'WHERE deployment=$1 AND journal=$2', self.deployment, key)
            directory = base if generation==0 else base+'-g%020d'%generation
            await db.execute('INSERT INTO qmt_storage.journals(deployment,journal,generation,directory,status) VALUES($1,$2,$3,$4,\'ACTIVE\')',
                             self.deployment,key,generation,directory)
            return dict(journal=key,generation=generation,directory=directory,status='ACTIVE')
        return (await self._operation('journal-open:'+uuid4().hex,'journal_open',
                                     dict(key=key,base=base,maximum=maximum),apply)).value

    async def seal_journal(self, key, generation,record_count):
        async def apply(db):
            row=await db.fetchrow('SELECT * FROM qmt_storage.journals WHERE deployment=$1 AND journal=$2 '
                                 'AND generation=$3 FOR UPDATE',self.deployment,key,generation)
            if row is None: raise ValueError('unknown Journal generation')
            if row['status']=='ACTIVE':
                await db.execute("UPDATE qmt_storage.journals SET status='SEALED',record_count=$4 WHERE deployment=$1 AND journal=$2 AND generation=$3",
                                 self.deployment,key,generation,record_count)
            return dict(sealed=generation)
        return await self._operation('journal-seal:'+key+':'+str(generation),'journal_seal',
                                     dict(key=key,generation=generation,records=record_count),apply)

    async def guard_receipt_location(self, db, location):
        """Lock against GC until a new recovery reference commits."""
        from .metadata import Conflict
        if location.get('format')!='qmt.journal.v1':return
        row=await db.fetchrow('SELECT status FROM qmt_storage.journals WHERE deployment=$1 AND directory=$2 FOR SHARE',
                              self.deployment,location.get('directory'))
        if row and row['status'] in ('PLANNED','COLLECTED'):
            raise Conflict('Journal recovery reference has been retired')

    async def plan_journal_gc(self, key, generation):
        from .metadata import Conflict
        async def apply(db):
            row=await db.fetchrow('SELECT * FROM qmt_storage.journals WHERE deployment=$1 AND journal=$2 AND generation=$3 FOR UPDATE',
                                 self.deployment,key,generation)
            if row is None or row['status']=='ACTIVE':raise Conflict('only sealed Journals can be collected')
            if row['status'] in ('PLANNED','COLLECTED'):return dict(row)
            count=await db.fetchval("SELECT count(*) FROM qmt_storage.receipts WHERE deployment=$1 AND location->>'directory'=$2",
                                   self.deployment,row['directory'])
            if row['record_count'] is None or count!=row['record_count']:
                raise Conflict('unregistered native records require explicit reconciliation before GC')
            unresolved=await db.fetchval("SELECT 1 FROM qmt_storage.receipts r WHERE r.deployment=$1 AND r.location->>'directory'=$2 "
                "AND NOT r.released AND NOT EXISTS(SELECT 1 FROM qmt_storage.manifest m WHERE m.deployment=r.deployment "
                "AND m.receipt_id=r.receipt_id AND m.object_reference IS NOT NULL) LIMIT 1",self.deployment,row['directory'])
            if unresolved:raise Conflict('unreleased payload requires recovery-root reconciliation')
            pinned=await db.fetchval('''SELECT 1 FROM qmt_storage.receipts r WHERE r.deployment=$1
                AND r.location->>'directory'=$2 AND (
                EXISTS(SELECT 1 FROM qmt_storage.event_log e WHERE e.deployment=r.deployment AND e.receipt_id=r.receipt_id)
                OR EXISTS(SELECT 1 FROM qmt_storage.event_bases e WHERE e.deployment=r.deployment AND e.receipt_id=r.receipt_id)
                OR EXISTS(SELECT 1 FROM qmt_storage.event_base_parts e WHERE e.deployment=r.deployment AND e.receipt_id=r.receipt_id)
                OR EXISTS(SELECT 1 FROM qmt_storage.decisions e WHERE e.deployment=r.deployment AND e.receipt_id=r.receipt_id)
                OR EXISTS(SELECT 1 FROM qmt_storage.outbox e WHERE e.deployment=r.deployment AND e.receipt_id=r.receipt_id)
                OR EXISTS(SELECT 1 FROM qmt_storage.ipc_messages e WHERE e.deployment=r.deployment AND e.receipt_id=r.receipt_id)
                OR EXISTS(SELECT 1 FROM qmt_storage.manifest m WHERE m.deployment=r.deployment AND m.receipt_id=r.receipt_id
                          AND NOT m.retired AND m.object_reference IS NULL)) LIMIT 1''',self.deployment,row['directory'])
            if pinned:raise Conflict('recovery, publication or archive reference pins Journal')
            await db.execute("UPDATE qmt_storage.journals SET status='PLANNED' WHERE deployment=$1 AND journal=$2 AND generation=$3",
                             self.deployment,key,generation)
            return dict(row,status='PLANNED')
        # A failed pinned attempt must remain retryable after roots advance.
        return (await self._operation('journal-gc-plan:'+key+':'+str(generation),'journal_gc_plan',
                                     dict(key=key,generation=generation),apply)).value

    async def confirm_journal_gc(self, key, generation, directory):
        from .metadata import Conflict
        async def apply(db):
            changed=await db.fetchval("UPDATE qmt_storage.journals SET status='COLLECTED' WHERE deployment=$1 AND journal=$2 "
                "AND generation=$3 AND directory=$4 AND status IN ('PLANNED','COLLECTED') RETURNING 1",
                self.deployment,key,generation,directory)
            if not changed:raise Conflict('Journal deletion does not match its planned identity')
            return dict(collected=generation)
        return await self._operation('journal-gc-ack:'+key+':'+str(generation),'journal_gc_ack',
                                     dict(key=key,generation=generation,directory=directory),apply)

    async def compact_events(self, namespace, revision, checksum, receipt_id):
        from .metadata import Conflict,digest
        async def apply(db):
            receipt=await self._receipt(db,receipt_id)
            head=await db.fetchrow('SELECT revision,checksum FROM qmt_storage.event_heads WHERE deployment=$1 AND namespace=$2 FOR UPDATE',
                                  self.deployment,namespace)
            if head is None or (head['revision'],head['checksum'])!=(revision,digest(checksum)):
                raise Conflict('event snapshot cut changed')
            event=await db.fetchrow('SELECT * FROM qmt_storage.event_log WHERE deployment=$1 AND namespace=$2 AND revision=$3',
                                   self.deployment,namespace,revision)
            if event is None or event['receipt_id']!=receipt_id:raise Conflict('snapshot must be the current durable event')
            old=await db.fetch('SELECT receipt_id FROM qmt_storage.event_log WHERE deployment=$1 AND namespace=$2 AND revision<=$3 '
                'UNION SELECT receipt_id FROM qmt_storage.event_bases WHERE deployment=$1 AND namespace=$2',self.deployment,namespace,revision)
            await db.execute('DELETE FROM qmt_storage.event_base_parts WHERE deployment=$1 AND namespace=$2',self.deployment,namespace)
            await db.execute('INSERT INTO qmt_storage.event_bases(deployment,namespace,revision,checksum,receipt_id) VALUES($1,$2,$3,$4,$5) '
                'ON CONFLICT(deployment,namespace) DO UPDATE SET revision=excluded.revision,checksum=excluded.checksum,receipt_id=excluded.receipt_id',
                self.deployment,namespace,revision,head['checksum'],receipt_id)
            await db.execute('DELETE FROM qmt_storage.event_log WHERE deployment=$1 AND namespace=$2 AND revision<=$3',
                             self.deployment,namespace,revision)
            await self.release_payloads(db,[r['receipt_id'] for r in old if r['receipt_id']!=receipt_id])
            return dict(revision=revision)
        return await self._operation('event-base:'+receipt_id,'event_compact',
            dict(namespace=namespace,revision=revision,checksum=checksum,receipt_id=receipt_id),apply)

    async def release_payloads(self,db,identities):
        if not identities:return
        await db.fetch("SELECT j.directory FROM qmt_storage.journals j WHERE j.deployment=$1 AND EXISTS "
            "(SELECT 1 FROM qmt_storage.receipts r WHERE r.deployment=j.deployment AND r.receipt_id=ANY($2) "
            "AND r.location->>'directory'=j.directory) ORDER BY j.directory FOR UPDATE",self.deployment,identities)
        await db.execute('''UPDATE qmt_storage.receipts r SET released=true WHERE r.deployment=$1 AND r.receipt_id=ANY($2)
            AND NOT EXISTS(SELECT 1 FROM qmt_storage.event_log e WHERE e.deployment=r.deployment AND e.receipt_id=r.receipt_id)
            AND NOT EXISTS(SELECT 1 FROM qmt_storage.event_bases e WHERE e.deployment=r.deployment AND e.receipt_id=r.receipt_id)
            AND NOT EXISTS(SELECT 1 FROM qmt_storage.event_base_parts e WHERE e.deployment=r.deployment AND e.receipt_id=r.receipt_id)
            AND NOT EXISTS(SELECT 1 FROM qmt_storage.outbox e WHERE e.deployment=r.deployment AND e.receipt_id=r.receipt_id)
            AND NOT EXISTS(SELECT 1 FROM qmt_storage.decisions e WHERE e.deployment=r.deployment AND e.receipt_id=r.receipt_id)
            AND NOT EXISTS(SELECT 1 FROM qmt_storage.ipc_messages e WHERE e.deployment=r.deployment AND e.receipt_id=r.receipt_id)
            AND NOT EXISTS(SELECT 1 FROM qmt_storage.manifest e WHERE e.deployment=r.deployment AND e.receipt_id=r.receipt_id AND NOT e.retired)
            ''',self.deployment,identities)

    async def event_base(self, namespace):
        async with self._admission(256):
            async with self._transaction() as db:
                row=await db.fetchrow('SELECT b.*,b.payload_sha256 AS snapshot_sha256,r.location,r.payload_bytes,r.payload_sha256 FROM qmt_storage.event_bases b '
                    'JOIN qmt_storage.receipts r USING(deployment,receipt_id) WHERE b.deployment=$1 AND b.namespace=$2',
                    self.deployment,namespace)
                if row is None:return None
                result=dict(row)
                result['parts']=[dict(r) for r in await db.fetch(
                    'SELECT p.ordinal,r.* FROM qmt_storage.event_base_parts p JOIN qmt_storage.receipts r USING(deployment,receipt_id) '
                    'WHERE p.deployment=$1 AND p.namespace=$2 ORDER BY p.ordinal',self.deployment,namespace)]
                return result

    async def compact_event_parts(self, namespace, revision, checksum, receipts, payload_sha256):
        from .metadata import Conflict,digest
        if not 1<=len(receipts)<=256:raise ValueError('snapshot part quota')
        async def apply(db):
            head=await db.fetchrow('SELECT revision,checksum FROM qmt_storage.event_heads '
                'WHERE deployment=$1 AND namespace=$2 FOR UPDATE',self.deployment,namespace)
            if head is None or (head['revision'],head['checksum'])!=(revision,digest(checksum)):
                raise Conflict('event snapshot cut changed')
            for receipt in receipts:await self._receipt(db,receipt)
            old=await db.fetch('SELECT receipt_id FROM qmt_storage.event_log WHERE deployment=$1 AND namespace=$2 AND revision<=$3 '
                'UNION SELECT receipt_id FROM qmt_storage.event_bases WHERE deployment=$1 AND namespace=$2 '
                'UNION SELECT receipt_id FROM qmt_storage.event_base_parts WHERE deployment=$1 AND namespace=$2',
                self.deployment,namespace,revision)
            await db.execute('DELETE FROM qmt_storage.event_base_parts WHERE deployment=$1 AND namespace=$2',self.deployment,namespace)
            await db.execute('INSERT INTO qmt_storage.event_bases(deployment,namespace,revision,checksum,receipt_id,payload_sha256) '
                'VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(deployment,namespace) DO UPDATE SET revision=excluded.revision,'
                'checksum=excluded.checksum,receipt_id=excluded.receipt_id,payload_sha256=excluded.payload_sha256',
                self.deployment,namespace,revision,head['checksum'],receipts[0],digest(payload_sha256))
            await db.executemany('INSERT INTO qmt_storage.event_base_parts VALUES($1,$2,$3,$4)',
                [(self.deployment,namespace,i,r) for i,r in enumerate(receipts)])
            await db.execute('DELETE FROM qmt_storage.event_log WHERE deployment=$1 AND namespace=$2 AND revision<=$3',
                self.deployment,namespace,revision)
            await self.release_payloads(db,[r['receipt_id'] for r in old if r['receipt_id'] not in receipts])
            return dict(revision=revision,parts=len(receipts))
        return await self._operation('event-base:'+receipts[0],'event_compact_parts',
            dict(namespace=namespace,revision=revision,checksum=checksum,receipts=receipts,sha256=payload_sha256),apply)

    async def object_gc_page(self, *, limit=16):
        from .metadata import integer
        integer(limit,1,128)
        async with self._admission(512):
            async with self._transaction() as db:
                rows=await db.fetch("SELECT g.*,m.row_count FROM qmt_storage.object_gc g JOIN qmt_storage.manifest m "
                    "USING(deployment,batch_id) WHERE g.deployment=$1 AND g.status='PLANNED' ORDER BY g.batch_id LIMIT $2",
                    self.deployment,limit)
                return [dict(r) for r in rows]
