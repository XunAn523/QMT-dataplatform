"""Transactional archive directory. Physical I/O is done by pinned verifiers.

Imports promote only a contiguous per-stream prefix. A query lease captures the
generation, publication cut, coverage and exact batch set in one transaction.
GC first tombstones metadata; deletion is an idempotent external task.
"""
from datetime import date


class Catalog:
    async def register_stream(self,meta):
        from uuid import uuid4
        from .metadata import Conflict,canonical
        from realtime.fit_archive.records import stream
        if stream(meta['run'],meta['shard'],meta['day'],meta['profile'],meta['engine'])!=meta:
            raise ValueError('canonical archive stream required')
        async def apply(db):
            await db.execute('INSERT INTO qmt_storage.streams VALUES($1,$2,$3,$4,0,false) ON CONFLICT DO NOTHING',
                self.deployment,meta['run'],meta['shard'],meta)
            row=await db.fetchrow('SELECT * FROM qmt_storage.streams WHERE deployment=$1 AND run=$2 AND shard=$3',
                self.deployment,meta['run'],meta['shard'])
            if row['metadata']!=meta:raise Conflict('stream metadata changed')
            return dict(row)
        return (await self._operation('stream-open:'+uuid4().hex,'stream_open',meta,apply)).value

    async def stream_range(self,run,shard,first,last):
        from .metadata import name,integer,Backpressure
        name(run);name(shard);integer(first,1);integer(last,first)
        async with self._admission(512):
            async with self._transaction() as db:
                state=await db.fetchrow('SELECT * FROM qmt_storage.streams WHERE deployment=$1 AND run=$2 AND shard=$3',
                                        self.deployment,run,shard)
                batches=await db.fetch('SELECT * FROM qmt_storage.manifest WHERE deployment=$1 AND run=$2 AND shard=$3 '
                    'AND last_seq>=$4 AND first_seq<=$5 ORDER BY first_seq LIMIT 1025',self.deployment,run,shard,first,last)
                if len(batches)>1024:raise Backpressure('retry range exceeds a bounded archive group')
                return (dict(state) if state else None),[dict(b) for b in batches]

    async def active_generation(self):
        async with self._admission(128):
            async with self._transaction() as db:
                return await db.fetchval('SELECT name FROM qmt_storage.generations WHERE deployment=$1 AND active',self.deployment)

    async def archive_work(self, generation, *, limit=16):
        from .metadata import name, integer
        name(generation);integer(limit,1,128)
        async with self._admission(512):
            async with self._transaction() as db:
                return [dict(r) for r in await db.fetch('SELECT m.*,i.status FROM qmt_storage.manifest m '
                    'LEFT JOIN qmt_storage.imports i ON i.deployment=m.deployment AND i.batch_id=m.batch_id AND i.generation=$2 '
                    "WHERE m.deployment=$1 AND NOT m.retired AND coalesce(i.status,'PENDING')<>'QUERYABLE' "
                    'ORDER BY m.run,m.shard,m.first_seq LIMIT $3',self.deployment,generation,limit)]

    async def catalog_page(self, *, after=None, limit=100, active_only=True):
        from .metadata import integer, name
        integer(limit, 1, 1024)
        if after is not None:
            if len(after) != 3:
                raise ValueError('invalid catalog cursor')
            name(after[0]); name(after[1]); integer(after[2], 1)
        cursor = after or ('','',0)
        async with self._admission(1024):
            async with self._transaction() as db:
                rows = await db.fetch('SELECT m.*,r.location,r.payload_sha256,r.payload_bytes,r.epoch,r.stream '
                    'FROM qmt_storage.manifest m JOIN qmt_storage.receipts r USING(deployment,receipt_id) '
                    'WHERE m.deployment=$1 AND (m.run,m.shard,m.first_seq)>($2,$3,$4) '
                    'AND (NOT $5 OR NOT m.retired) ORDER BY m.run,m.shard,m.first_seq LIMIT $6',
                    self.deployment,*cursor,active_only,limit)
                return [dict(r) for r in rows]

    async def receipt_view(self, receipt_id):
        from .metadata import name, Conflict
        name(receipt_id)
        async with self._admission(512):
            async with self._transaction() as db:
                row = await db.fetchrow('SELECT * FROM qmt_storage.receipts WHERE deployment=$1 AND receipt_id=$2',
                                        self.deployment, receipt_id)
                if row is None:
                    raise Conflict('receipt not registered')
                return dict(row)

    async def manifest(self, op_id, *, batch_id, receipt_id, run, shard, first_seq,
                       last_seq, row_count, rows_sha256, metadata, gaps=()):
        from .metadata import Conflict, name, integer, digest, canonical
        for value in (batch_id, receipt_id, run, shard):
            name(value)
        integer(first_seq, 1); integer(last_seq, first_seq); integer(row_count, 1, 1024)
        hashed = digest(rows_sha256)
        if not isinstance(metadata, dict) or metadata.get('run') != run or metadata.get('shard') != shard:
            raise ValueError('stream metadata identity differs')
        if not metadata.get('profile') or date.fromisoformat(metadata['day']).isoformat() != metadata['day']:
            raise ValueError('canonical stream day/profile required')
        if len(canonical(metadata)) > 16384 or len(gaps) > 1024:
            raise ValueError('manifest metadata bound')
        gaps = [list(g) for g in gaps]
        for gap in gaps:
            if len(gap) != 3 or not isinstance(gap[2], str) or len(gap[2]) > 256:
                raise ValueError('invalid gap')
            integer(gap[0], first_seq, last_seq); integer(gap[1], gap[0], last_seq)
        body = dict(batch_id=batch_id,receipt_id=receipt_id,run=run,shard=shard,first_seq=first_seq,
                    last_seq=last_seq,row_count=row_count,rows_sha256=rows_sha256,metadata=metadata,gaps=gaps)

        async def apply(db):
            receipt = await self._receipt(db, receipt_id)
            # A receipt can wrap an encoded group; the group checksum differs
            # from the byte-level Journal hash. The trusted caller verifies both.
            if receipt['first_seq'] != first_seq or receipt['last_seq'] != last_seq:
                raise Conflict('manifest range differs from verified receipt')
            old = await db.fetchrow('SELECT * FROM qmt_storage.manifest WHERE deployment=$1 AND batch_id=$2',
                                    self.deployment, batch_id)
            stream = await db.fetchrow('SELECT * FROM qmt_storage.streams WHERE deployment=$1 AND run=$2 AND shard=$3',
                                       self.deployment, run, shard)
            if stream and stream['metadata'] != metadata:
                raise Conflict('stream metadata changed')
            if old:
                fields = ('receipt_id','run','shard','first_seq','last_seq','row_count','gaps')
                if any(old[k] != body[k] for k in fields) or old['rows_sha256'] != hashed:
                    raise Conflict('manifest identity content differs')
                return {'batch_id': batch_id, 'durable': stream['durable']}
            if (stream and stream['sealed']) or first_seq != (stream['durable'] if stream else 0)+1:
                raise Conflict('stream sealed, overlapping range or noncontiguous append')
            await db.execute('INSERT INTO qmt_storage.streams VALUES($1,$2,$3,$4,$5,false) '
                             'ON CONFLICT(deployment,run,shard) DO UPDATE SET durable=excluded.durable',
                             self.deployment, run, shard, metadata, last_seq)
            await db.execute('INSERT INTO qmt_storage.manifest '
                             '(deployment,batch_id,receipt_id,run,shard,first_seq,last_seq,row_count,rows_sha256,gaps,created_ns) '
                             'VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,(extract(epoch from clock_timestamp())*1000000000)::bigint)',
                             self.deployment, batch_id, receipt_id, run, shard, first_seq, last_seq, row_count, hashed, gaps)
            return {'batch_id': batch_id, 'durable': last_seq}
        return await self._operation(op_id, 'manifest', body, apply)

    async def seal_stream(self, op_id, run, shard, expected_prefix):
        from .metadata import Conflict, name, integer
        name(run); name(shard); integer(expected_prefix)

        async def apply(db):
            row = await db.fetchval('UPDATE qmt_storage.streams SET sealed=true WHERE deployment=$1 AND run=$2 '
                                    'AND shard=$3 AND durable=$4 RETURNING 1', self.deployment, run, shard, expected_prefix)
            if row is None:
                raise Conflict('stream seal prefix differs')
            return {'sealed': expected_prefix}
        return await self._operation(op_id, 'seal', dict(run=run,shard=shard,prefix=expected_prefix), apply)

    async def batch(self, batch_id):
        from .metadata import name, Conflict
        name(batch_id)
        async with self._admission(512):
            async with self._transaction() as db:
                row = await db.fetchrow('SELECT * FROM qmt_storage.manifest WHERE deployment=$1 AND batch_id=$2',
                                        self.deployment, batch_id)
                if row is None:
                    raise Conflict('unknown batch')
                return dict(row)

    async def archive_object(self, op_id, batch_id, reference):
        from .metadata import Conflict, canonical
        if self.objects is None or len(canonical(reference)) > 16384:
            raise Conflict('bounded verified immutable object required')
        batch = await self.batch(batch_id)
        async with self._pin(self.objects, reference, batch) as verified:
            if verified != reference:
                raise Conflict('object verifier returned different reference')

            async def apply(db):
                current = await db.fetchrow('SELECT * FROM qmt_storage.manifest WHERE deployment=$1 AND batch_id=$2',
                                            self.deployment, batch_id)
                if current['retired'] or current['rows_sha256'] != batch['rows_sha256']:
                    raise Conflict('batch retired or changed during object verification')
                if current['object_reference'] is not None and current['object_reference'] != reference:
                    raise Conflict('object replacement needs explicit compaction transaction')
                await db.execute('UPDATE qmt_storage.manifest SET object_reference=$3 WHERE deployment=$1 AND batch_id=$2',
                                 self.deployment, batch_id, reference)
                return {'archived': batch_id}
            return await self._operation(op_id, 'object', dict(batch=batch_id,reference=reference), apply)

    async def generation(self, op_id, generation, *, activate=False, expected_active=None):
        from .metadata import Conflict, name
        name(generation)
        if expected_active is not None:
            name(expected_active)

        async def apply(db):
            await db.execute('INSERT INTO qmt_storage.generations VALUES($1,$2,false) ON CONFLICT DO NOTHING',
                             self.deployment, generation)
            if activate:
                actual = await db.fetchval('SELECT name FROM qmt_storage.generations WHERE deployment=$1 AND active',
                                           self.deployment)
                if actual != expected_active:
                    raise Conflict('active generation changed')
                missing = await db.fetchval('SELECT count(*) FROM qmt_storage.manifest m LEFT JOIN qmt_storage.imports i '
                    'ON i.deployment=m.deployment AND i.batch_id=m.batch_id AND i.generation=$2 '
                    "WHERE m.deployment=$1 AND NOT m.retired AND m.object_reference IS NOT NULL AND coalesce(i.status,'MISSING')<>'QUERYABLE'",
                    self.deployment, generation)
                if missing:
                    raise Conflict('generation lacks verified contiguous archive coverage')
                await db.execute('UPDATE qmt_storage.generations SET active=false WHERE deployment=$1 AND active', self.deployment)
                await db.execute('UPDATE qmt_storage.generations SET active=true WHERE deployment=$1 AND name=$2',
                                 self.deployment, generation)
            return {'generation': generation, 'activated': activate}
        return await self._operation(op_id, 'generation', dict(generation=generation,activate=activate,expected=expected_active), apply)

    async def begin_import(self, op_id, generation, batch_id):
        from .metadata import Conflict, name
        name(generation); name(batch_id)

        async def apply(db):
            row = await db.fetchrow('SELECT * FROM qmt_storage.manifest WHERE deployment=$1 AND batch_id=$2',
                                    self.deployment, batch_id)
            if row is None or row['retired'] or row['object_reference'] is None:
                raise Conflict('immutable archive object required before import')
            await db.execute("INSERT INTO qmt_storage.imports(deployment,generation,batch_id,status) VALUES($1,$2,$3,'PENDING') "
                             'ON CONFLICT DO NOTHING', self.deployment, generation, batch_id)
            status = await db.fetchval('SELECT status FROM qmt_storage.imports WHERE deployment=$1 AND generation=$2 AND batch_id=$3',
                                      self.deployment, generation, batch_id)
            if status == 'QUARANTINED':
                raise Conflict('quarantined import cannot be retried in this generation')
            if status in {'PENDING','INGESTING'}:
                status = 'INGESTING'
                await db.execute("UPDATE qmt_storage.imports SET status='INGESTING',error=NULL "
                                 'WHERE deployment=$1 AND generation=$2 AND batch_id=$3', self.deployment, generation, batch_id)
            return {'status': status}
        return await self._operation(op_id, 'import_begin', dict(generation=generation,batch=batch_id), apply)

    async def fail_import(self, op_id, generation, batch_id, *, conflict, error):
        from .metadata import name, Conflict
        name(generation); name(batch_id)
        if not isinstance(error, str) or len(error) > 512 or type(conflict) is not bool:
            raise ValueError('bounded import error required')

        async def apply(db):
            status = await db.fetchval('SELECT status FROM qmt_storage.imports WHERE deployment=$1 AND generation=$2 AND batch_id=$3',
                                      self.deployment, generation, batch_id)
            if status not in {'PENDING','INGESTING'}:
                raise Conflict('cannot retract verified publication through retry error')
            status = 'QUARANTINED' if conflict else 'PENDING'
            await db.execute('UPDATE qmt_storage.imports SET status=$4,error=$5 WHERE deployment=$1 AND generation=$2 AND batch_id=$3',
                             self.deployment, generation, batch_id, status, error)
            return {'status': status}
        return await self._operation(op_id, 'import_fail', dict(generation=generation,batch=batch_id,conflict=conflict,error=error), apply)

    async def finish_import(self, op_id, generation, batch_id):
        from .metadata import Conflict, canonical, name, Backpressure
        name(generation)
        if self.projection is None:
            raise Conflict('trusted projection readback verifier required')
        batch = await self.batch(batch_id)
        async with self._pin(self.projection, generation, batch) as proof:
            if not isinstance(proof, dict) or len(canonical(proof)) > 16384:
                raise Conflict('invalid bounded projection proof')

            async def apply(db):
                current = await db.fetchrow('SELECT * FROM qmt_storage.manifest WHERE deployment=$1 AND batch_id=$2',
                                            self.deployment, batch_id)
                if current['retired'] or current['object_reference'] != batch['object_reference']:
                    raise Conflict('archive changed during projection verification')
                status = await db.fetchval('SELECT status FROM qmt_storage.imports WHERE deployment=$1 AND generation=$2 AND batch_id=$3',
                                          self.deployment, generation, batch_id)
                if status not in {'INGESTING','VERIFIED','QUERYABLE'}:
                    raise Conflict('import must be started and not quarantined')
                if status != 'QUERYABLE':
                    await db.execute("UPDATE qmt_storage.imports SET status='VERIFIED',replica_proof=$4,error=NULL "
                                     'WHERE deployment=$1 AND generation=$2 AND batch_id=$3', self.deployment, generation, batch_id, proof)
                # All ranges were registered contiguously; stop at the first
                # unverified non-retired group, never publish a later hole.
                rows = await db.fetch('SELECT m.batch_id,m.retired,i.status FROM qmt_storage.manifest m LEFT JOIN qmt_storage.imports i '
                                     'ON i.deployment=m.deployment AND i.batch_id=m.batch_id AND i.generation=$2 '
                                     'WHERE m.deployment=$1 AND m.run=$3 AND m.shard=$4 AND NOT m.retired '
                                     "AND coalesce(i.status,'MISSING')<>'QUERYABLE' ORDER BY m.first_seq LIMIT 65537",
                                     self.deployment, generation, batch['run'], batch['shard'])
                promoted = []
                if len(rows) > 65536:
                    raise Backpressure('unpublished catalog range bound; repair earliest missing import first')
                for row in rows:
                    if row['retired'] or row['status'] == 'QUERYABLE':
                        continue
                    if row['status'] != 'VERIFIED':
                        break
                    publication = await db.fetchval('UPDATE qmt_storage.publication_clock SET value=value+1 WHERE deployment=$1 RETURNING value',
                                                    self.deployment)
                    await db.execute("UPDATE qmt_storage.imports SET status='QUERYABLE',publication=$4 "
                                     'WHERE deployment=$1 AND generation=$2 AND batch_id=$3',
                                     self.deployment, generation, row['batch_id'], publication)
                    promoted.append(row['batch_id'])
                return {'promoted': promoted}
            return await self._operation(op_id, 'import_verified', dict(generation=generation,batch=batch_id,proof=proof), apply)

    async def snapshot(self, op_id, token, *, profile, run=None, day=None, symbol=None, lease_seconds=300):
        from .metadata import Conflict, Backpressure, name, integer, canonical
        name(token); name(profile); integer(lease_seconds, 1, 3600)
        filters = {k:v for k,v in dict(profile=profile,run=run,day=day).items() if v is not None}

        async def apply(db):
            now = await db.fetchval('SELECT (extract(epoch from clock_timestamp())*1000000000)::bigint')
            await db.execute('DELETE FROM qmt_storage.snapshots WHERE deployment=$1 AND expires_ns<=$2', self.deployment, now)
            generation = await db.fetchval('SELECT name FROM qmt_storage.generations WHERE deployment=$1 AND active', self.deployment)
            if generation is None:
                raise Conflict('no active query generation')
            count = await db.fetchval('SELECT count(*) FROM qmt_storage.snapshots WHERE deployment=$1', self.deployment)
            if count >= 8192:
                raise Backpressure('snapshot lease capacity')
            publication = await db.fetchval('SELECT value FROM qmt_storage.publication_clock WHERE deployment=$1', self.deployment)
            streams = await db.fetch('SELECT * FROM qmt_storage.streams WHERE deployment=$1 AND metadata @> $2 ORDER BY run,shard LIMIT 65537',
                                     self.deployment, filters)
            coverage, pinned = [], []
            if len(streams) > 65536:
                raise Backpressure('snapshot stream coverage bound; narrow filters')
            coverage_bytes = 0
            for stream in streams:
                rows = await db.fetch('SELECT m.*,i.status,i.publication FROM qmt_storage.manifest m LEFT JOIN qmt_storage.imports i '
                                     'ON i.deployment=m.deployment AND i.batch_id=m.batch_id AND i.generation=$2 '
                                     'WHERE m.deployment=$1 AND m.run=$3 AND m.shard=$4 ORDER BY m.first_seq LIMIT 65537',
                                     self.deployment, generation, stream['run'], stream['shard'])
                archived = queryable = 0
                if len(rows) > 65536:
                    raise Backpressure('snapshot batch coverage bound; maintenance required')
                gaps = []
                for row in rows:
                    gaps.extend(row['gaps'])
                    if row['retired']:
                        gaps.append([row['first_seq'],row['last_seq'],'expired'])
                    if row['retired'] or row['object_reference'] is not None:
                        if row['first_seq'] == archived+1:
                            archived = row['last_seq']
                    readable = (row['object_reference'] is not None and row['status'] == 'QUERYABLE'
                                and row['publication'] <= publication)
                    if row['first_seq'] == queryable+1 and (row['retired'] or readable):
                        queryable = row['last_seq']
                        if not row['retired']:
                            pinned.append(row['batch_id'])
                    elif row['status'] == 'QUARANTINED':
                        gaps.append([row['first_seq'],row['last_seq'],'ClickHouse quarantined'])
                coverage.append(dict(stream=stream['metadata'],generated=stream['durable'] if stream['sealed'] else None,
                    local_durable=stream['durable'],archived_prefix=archived,queryable_prefix=queryable,
                    complete_queryable_prefix=min([queryable,*(g[0]-1 for g in gaps)]),gaps=sorted(gaps),
                    unknown_tail=not stream['sealed'],replicated_committed='N/A',remote_durable='N/A'))
                coverage_bytes += len(canonical(coverage[-1]))
                if len(pinned) > 65536 or coverage_bytes > 16*1024*1024:
                    raise Backpressure('snapshot coverage byte/item bound')
            if len(pinned) > 65536 or len(canonical(coverage)) > 16*1024*1024:
                raise Backpressure('snapshot coverage bound')
            expires = now+lease_seconds*1_000_000_000
            await db.execute('INSERT INTO qmt_storage.snapshots VALUES($1,$2,$3,$4,$5,$6,$7)', self.deployment,
                             token, generation, publication, dict(filters,symbol=symbol), coverage, expires)
            await db.executemany('INSERT INTO qmt_storage.snapshot_batches VALUES($1,$2,$3)',
                                 [(self.deployment,token,b) for b in pinned])
            return dict(token=token,generation=generation,publication=publication,coverage=coverage,expires_ns=expires)
        return await self._operation(op_id, 'snapshot', dict(token=token,filters=filters,symbol=symbol,lease=lease_seconds), apply)

    async def snapshot_page(self, token, *, after=None, limit=100):
        from .metadata import name, integer, Conflict
        name(token); integer(limit, 1, 1024)
        if after is not None:
            if len(after) != 3:
                raise ValueError('invalid batch cursor')
            name(after[0]); name(after[1]); integer(after[2], 1)
        async with self._admission(1024):
            async with self._transaction() as db:
                snap = await db.fetchrow('SELECT * FROM qmt_storage.snapshots WHERE deployment=$1 AND token=$2 '
                    'AND expires_ns>(extract(epoch from clock_timestamp())*1000000000)::bigint', self.deployment, token)
                if snap is None:
                    raise Conflict('unknown or expired snapshot')
                cursor = after or ('','',0)
                rows = await db.fetch('SELECT m.* FROM qmt_storage.snapshot_batches s JOIN qmt_storage.manifest m '
                                     'USING(deployment,batch_id) WHERE s.deployment=$1 AND s.token=$2 '
                                     'AND (m.run,m.shard,m.first_seq)>($3,$4,$5) ORDER BY m.run,m.shard,m.first_seq LIMIT $6',
                                     self.deployment, token, *cursor, limit)
                if any(r['retired'] or r['object_reference'] is None for r in rows):
                    raise Conflict('pinned snapshot object unexpectedly unavailable')
                return dict(snapshot=dict(snap),batches=[dict(r) for r in rows])

    async def release_snapshot(self, op_id, token):
        from .metadata import name
        name(token)

        async def apply(db):
            await db.execute('DELETE FROM qmt_storage.snapshots WHERE deployment=$1 AND token=$2', self.deployment, token)
            return {'released': token}
        return await self._operation(op_id, 'snapshot_release', {'token':token}, apply)

    async def retire(self, op_id, batch_id, *, trading_day_before, created_before_ns):
        from .metadata import name, integer, Conflict
        name(batch_id); integer(created_before_ns)
        if date.fromisoformat(trading_day_before).isoformat() != trading_day_before:
            raise ValueError('canonical retention day required')

        async def apply(db):
            now = await db.fetchval('SELECT (extract(epoch from clock_timestamp())*1000000000)::bigint')
            if created_before_ns > now:
                raise Conflict('retention time cannot be in the future')
            row = await db.fetchrow('SELECT m.*,s.sealed,s.metadata FROM qmt_storage.manifest m '
                                    'JOIN qmt_storage.streams s USING(deployment,run,shard) WHERE m.deployment=$1 AND m.batch_id=$2',
                                    self.deployment, batch_id)
            if row is None or not row['sealed'] or row['object_reference'] is None or row['created_ns'] >= created_before_ns:
                raise Conflict('retention requires sealed, archived, sufficiently old batch')
            if row['metadata']['day'] >= trading_day_before:
                raise Conflict('retention trading day not reached')
            pinned = await db.fetchval('SELECT 1 FROM qmt_storage.snapshot_batches b JOIN qmt_storage.snapshots s '
                                      'USING(deployment,token) WHERE b.deployment=$1 AND b.batch_id=$2 AND s.expires_ns>$3 LIMIT 1',
                                      self.deployment, batch_id, now)
            used = await db.fetchval('SELECT 1 FROM qmt_storage.outbox WHERE deployment=$1 AND receipt_id=$2 '
                                    'UNION ALL SELECT 1 FROM qmt_storage.decisions WHERE deployment=$1 AND receipt_id=$2 LIMIT 1',
                                    self.deployment, row['receipt_id'])
            if pinned or used:
                raise Conflict('active query or recovery/publication reference pins batch')
            await db.execute('UPDATE qmt_storage.manifest SET retired=true WHERE deployment=$1 AND batch_id=$2', self.deployment, batch_id)
            await db.execute("INSERT INTO qmt_storage.object_gc VALUES($1,$2,$3,'PLANNED') ON CONFLICT DO NOTHING",
                             self.deployment, batch_id, row['object_reference'])
            return {'retired': batch_id, 'reference': row['object_reference']}
        return await self._operation(op_id, 'retire', dict(batch=batch_id,day=trading_day_before,created_before_ns=created_before_ns), apply)

    async def confirm_gc(self, op_id, batch_id, reference):
        from .metadata import Conflict, name
        name(batch_id)

        async def apply(db):
            changed = await db.fetchval("UPDATE qmt_storage.object_gc SET status='CONFIRMED' WHERE deployment=$1 "
                                       'AND batch_id=$2 AND reference=$3 RETURNING 1', self.deployment, batch_id, reference)
            if not changed:
                raise Conflict('GC completion does not match planned object')
            return {'collected': batch_id}
        return await self._operation(op_id, 'gc_ack', dict(batch=batch_id,reference=reference), apply)
