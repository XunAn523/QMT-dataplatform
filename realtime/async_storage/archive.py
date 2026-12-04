"""L2 storage branch: native durable bytes -> PG directory -> Parquet -> CH.

This service owns its event loop/executor. The domain feeds immutable bytes via
the separate bounded ingress adapter. No storage completion publishes a Book.
"""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import replace, asdict
from hashlib import sha256
import json
from pathlib import Path
import time
from uuid import uuid4

from realtime.fit_archive.records import (canonical, validate_group, encode, sha,
    batch_identity, identifier, IntegrityError, ArchiveError)
from realtime.fit_archive.history import TABLES, table_rows, table_page_rows, new_generation
from .metadata import Metadata, Receipt, Policy, Conflict, CommitUnknown, Backpressure
from .native import Library, Configuration, NativeJournal
from . import files
from .rotation import RotatingJournal,SetLock,joined


def legacy_batch(batch):
    return dict(id=batch['batch_id'],first=batch['first_seq'],last=batch['last_seq'],rows=batch['row_count'],
                digest=batch['rows_sha256'].hex())


class Archive:
    def __init__(self, root, library, target, config):
        self.root=Path(root).resolve()
        self.root.mkdir(parents=True,exist_ok=True)  # storage management, before SourceReady
        self.library=library
        self.target=target
        self.config=config
        self.io=ThreadPoolExecutor(max_workers=1,thread_name_prefix='qmt-archive-files')
        self.io_pending=0
        self.writers={}
        self.stream_cursors={}
        self.proofs={}
        self.metadata=None
        self.ownership=None;self.read_only=False
        self.generation=None
        self.gc_cursor=None
        self.closed=False
        self.metrics=dict(journal_groups=0,journal_rows=0,parquet_groups=0,queryable_groups=0)
        self.timings=dict(local_durable_us=[],history_queryable_ms=[])

    @classmethod
    async def open(cls, root, dll, dsn, deployment, profile_sha256, *, target=None,
                   config=Configuration(), policy=Policy(),migration_token=None,read_only=False):
        self=cls(root,Library(dll),target,config)
        self.read_only=read_only
        try:
            if (self.root/'.qmt-restore-incomplete').exists():raise ArchiveError('restore incomplete; writer startup forbidden')
            marker=self.root/'.qmt-migration-incomplete'
            if marker.exists() and (migration_token is None or marker.read_text('ascii')!=migration_token):
                raise ArchiveError('offline migration incomplete; writer startup forbidden')
            if not read_only:
                self.ownership,cancelled=await joined(asyncio.to_thread(SetLock,self.root/'.archive-owner'))
                if cancelled:raise asyncio.CancelledError
            self.metadata=await Metadata.open(dsn,deployment,config.epoch,profile_sha256,receipts=self,
                objects=ObjectProof(self),projection=ProjectionProof(self),policy=policy)
            return self
        except BaseException:
            await self.close()
            raise

    async def work(self, fn, *args, **kwargs):
        if self.closed or self.io_pending>=16:
            raise Backpressure('archive I/O executor admission limit')
        self.io_pending+=1
        loop=asyncio.get_running_loop()
        future=loop.run_in_executor(self.io,lambda:fn(*args,**kwargs))
        try:
            return await asyncio.shield(future)
        except asyncio.CancelledError:
            # This worker owns file buffers/CH clients. Do not release references
            # while a synchronous library call still uses them.
            await future
            raise
        finally:self.io_pending-=1

    @asynccontextmanager
    async def pin(self, handle):
        if handle not in self.proofs:
            raise Conflict('unknown native durable completion handle')
        yield self.proofs[handle]

    async def start_stream(self, meta):
        if self.read_only:raise ArchiveError('history connection cannot create a native writer')
        key=identifier(meta['run']),identifier(meta['shard'])
        if key in self.writers:return
        if len(self.writers)>=8:
            raise Backpressure('active Journal writer bound')
        state=await self.metadata.register_stream(meta)
        if state['sealed']:raise Conflict('archive stream is sealed')
        stream=int.from_bytes(sha256(canonical(key)).digest()[:8],'big')&((1<<63)-1) or 1
        directory='journal/'+key[0]+'/'+key[1]
        writer=await RotatingJournal.open(self.root,self.library,replace(self.config,stream=stream),
                                          self.metadata,'.'.join(key),directory)
        self.writers[key]=(writer,directory)
        self.stream_cursors[key]=state

    async def append(self, rows):
        return await self.append_payload(validate_group(rows))

    async def append_payload(self, payload):
        # Decode only our owned immutable byte copy. Caller mutation during an
        # await cannot alter the metadata associated with native durable bytes.
        rows=files.archive_rows(payload)
        meta=rows[0]['stream'];first,last=rows[0]['seq'],rows[-1]['end']
        key=meta['run'],meta['shard']
        if key not in self.writers:
            raise Conflict('start_stream management barrier required before append')
        writer,directory=self.writers[key]
        cached=self.stream_cursors.get(key)
        if cached is None or first<=cached['durable']:
            state,overlap=await self.metadata.stream_range(*key,first,last)
            cached=state or dict(metadata=meta,durable=0,sealed=False)
            self.stream_cursors[key]=cached
            if cached['metadata']!=meta:raise IntegrityError('stream metadata changed')
            if first<=cached['durable']:
                existing=[]
                for batch in overlap:
                    if batch['retired']:raise IntegrityError('expired retry range')
                    old=await (self.read_parquet(batch) if batch['object_reference'] else self.read_native(batch))
                    existing.extend(r for r in old if first<=r['seq']<=last)
                prior=iter(existing);offset=0
                for row in rows:
                    if row['seq']>cached['durable']:break
                    if canonical(row)!=canonical(next(prior,None)):raise IntegrityError('conflicting archive retry')
                    offset+=1
                if offset==len(rows):return overlap[-1]['batch_id']
                rows=rows[offset:];payload=validate_group(rows);first=rows[0]['seq']
        if cached['metadata']!=meta or cached['sealed'] or first!=cached['durable']+1:
            raise IntegrityError('archive requires next contiguous unsealed stream prefix')
        batch_id=batch_identity(meta,first,last)
        started=time.perf_counter_ns()
        pos=await writer.append(batch_id[:32],payload)
        if len(self.timings['local_durable_us'])<65536:
            self.timings['local_durable_us'].append((time.perf_counter_ns()-started)/1000)
        receipt=Receipt(batch_id,'.'.join(key),self.config.epoch,first,last,sha(payload),len(payload),
                        dict(format='qmt.journal.v1',directory=writer.directory,position=pos),'local_durable')
        if len(self.proofs)>=64 and batch_id not in self.proofs:
            raise Backpressure('unregistered native receipt bound; reconcile pending operations')
        self.proofs[batch_id]=receipt
        await self.metadata.register_receipt('receipt:'+batch_id,batch_id)
        await self.metadata.manifest('manifest:'+batch_id,batch_id=batch_id,receipt_id=batch_id,
            run=meta['run'],shard=meta['shard'],first_seq=first,last_seq=last,row_count=len(rows),
            rows_sha256=sha(encode(rows)),metadata=meta,
            gaps=[[r['seq'],r['end'],r['body']['reason']] for r in rows if r['kind']=='gap'])
        del self.proofs[batch_id]
        self.stream_cursors[key]=dict(metadata=meta,durable=last,sealed=False)
        self.metrics['journal_groups']+=1;self.metrics['journal_rows']+=len(rows)
        return batch_id

    async def seal(self, meta, expected_prefix):
        key=meta['run'],meta['shard']
        writer,_=self.writers[key]
        await writer.seal()
        await self.metadata.seal_stream('seal:'+'.'.join(key)+':'+str(expected_prefix),*key,expected_prefix)
        del self.writers[key]
        self.stream_cursors.pop(key,None)

    async def read_native(self, batch):
        if batch.get('object_reference'):return await self.read_parquet(batch)
        receipt=await self.metadata.receipt_view(batch['receipt_id'])
        try:payload=await self.work(files.native_payload,self.root,receipt['location'])
        except FileNotFoundError:
            # A caller may hold the catalog cut from before immutable Parquet
            # took over. GC never authorizes missing data without that handoff.
            current=await self.metadata.batch(batch['batch_id'])
            if current['object_reference'] and not current['retired']:return await self.read_parquet(current)
            raise
        if sha(payload)!=receipt['payload_sha256'].hex() or len(payload)!=receipt['payload_bytes']:
            raise IntegrityError('registered native receipt content differs')
        return files.archive_rows(payload,batch)

    async def read_parquet(self, batch):
        if batch['retired'] or batch['object_reference'] is None:
            raise ArchiveError('batch not in immutable archive coverage')
        return await self.work(files.read_parquet,self.root,batch['object_reference'],batch)

    async def initialize_history(self):
        if self.target is None:raise ArchiveError('ClickHouse target required')
        active=await self.metadata.active_generation()
        if self.read_only and active is None:raise ArchiveError('read-only history has no active generation')
        generation=active or new_generation()
        await self.work(self.target.create,generation)
        if active is None:
            await self.metadata.generation('initial_generation:'+generation,generation,activate=True)
        self.generation=generation
        return generation

    async def archive_batch(self, batch_id):
        if self.read_only:raise ArchiveError('read-only history cannot archive')
        batch=await self.metadata.batch(batch_id)
        if batch['object_reference'] is not None:
            await self.read_parquet(batch)
            return batch['object_reference']
        rows=await self.read_native(batch)
        reference=await self.work(files.write_parquet,self.root,batch,rows)
        await self.metadata.archive_object('object:'+batch_id,batch_id,reference)
        self.metrics['parquet_groups']+=1
        return reference

    async def ingest(self, batch_id):
        if self.read_only:raise ArchiveError('read-only history cannot ingest')
        if self.generation is None:raise ArchiveError('history initialization required')
        await self.archive_batch(batch_id)
        await self.metadata.begin_import('import_begin:'+uuid4().hex,self.generation,batch_id)
        try:
            batch=await self.metadata.batch(batch_id)
            rows=await self.read_parquet(batch)
            expected=table_rows(legacy_batch(batch),rows)
            for table,wanted in expected.items():
                seen=set(await self.work(self.target.read,self.generation,table,batch_id))
                if seen-set(wanted):raise IntegrityError('ClickHouse contains conflicting rows')
                await self.work(self.target.write,self.generation,table,[r for r in wanted if r not in seen])
            await self.metadata.finish_import('import_verified:'+self.generation+':'+batch_id,self.generation,batch_id)
        except CommitUnknown:
            raise  # An unknown VERIFY commit must not be retracted into PENDING.
        except Exception as exc:
            await self.metadata.fail_import('import_failure:'+uuid4().hex,self.generation,batch_id,
                conflict=isinstance(exc,IntegrityError),error=type(exc).__name__)
            raise
        self.metrics['queryable_groups']+=1
        return batch_id

    async def drain_history(self):
        while batches:=await self.metadata.archive_work(self.generation):
            for batch in batches:
                if batch['status']=='QUARANTINED':raise IntegrityError('archive contains quarantined range')
                await self.ingest(batch['batch_id'])

    async def repair_history(self):
        """Recreate missing CH projections at their original publication cuts."""
        if self.read_only or self.target is None:raise ArchiveError('exclusive history repair owner required')
        async with self.metadata._admission(256):
            async with self.metadata._transaction() as db:
                rows=await db.fetch("SELECT i.generation,m.* FROM qmt_storage.imports i JOIN qmt_storage.manifest m "
                    "USING(deployment,batch_id) WHERE i.deployment=$1 AND i.status='QUERYABLE' AND NOT m.retired "
                    "ORDER BY i.generation,m.run,m.shard,m.first_seq LIMIT 100001",self.metadata.deployment)
        if len(rows)>100000:raise Backpressure('history repair range quota')
        generations=set()
        for source in rows:
            batch=dict(source);generation=batch.pop('generation')
            if generation not in generations:
                await self.work(self.target.create,generation);generations.add(generation)
            records=await self.read_parquet(batch)
            for table,wanted in table_rows(legacy_batch(batch),records).items():
                observed=set(await self.work(self.target.read,generation,table,batch['batch_id']))
                if observed-set(wanted):raise IntegrityError('history repair found conflicting projection')
                await self.work(self.target.write,generation,table,[r for r in wanted if r not in observed])
                if set(await self.work(self.target.read,generation,table,batch['batch_id']))!=set(wanted):
                    raise IntegrityError('history repair did not pass exact readback')
        return dict(repaired_batches=len(rows),generations=sorted(generations),publication_cut='unchanged')

    async def collect_objects(self):
        if self.read_only:raise ArchiveError('read-only history cannot collect objects')
        collected=[]
        for row in await self.metadata.object_gc_page():
            await self.work(files.delete_parquet,self.root,row['reference'])
            await self.metadata.confirm_gc('object-gc-ack:'+row['batch_id'],row['batch_id'],row['reference'])
            collected.append(row['batch_id'])
        return collected

    async def collect_journals(self,*,limit=16):
        if self.read_only:raise ArchiveError('read-only history cannot collect Journals')
        from .metadata import integer
        integer(limit,1,128)
        from .rotation import delete_journal
        cursor=self.gc_cursor or ('',-1)
        async with self.metadata._admission(256):
            async with self.metadata._transaction() as db:
                rows=await db.fetch("SELECT journal,generation FROM qmt_storage.journals WHERE deployment=$1 "
                    "AND status IN ('SEALED','PLANNED') AND (journal,generation)>($3,$4) ORDER BY journal,generation LIMIT $2",
                    self.metadata.deployment,limit,*cursor)
                if not rows and self.gc_cursor is not None:
                    rows=await db.fetch("SELECT journal,generation FROM qmt_storage.journals WHERE deployment=$1 "
                        "AND status IN ('SEALED','PLANNED') ORDER BY journal,generation LIMIT $2",self.metadata.deployment,limit)
        if not rows:self.gc_cursor=None
        collected=[]
        for row in rows:
            self.gc_cursor=(row['journal'],row['generation'])
            try:plan=await self.metadata.plan_journal_gc(row['journal'],row['generation'])
            except Conflict:continue
            await self.work(delete_journal,self.root,plan['directory'])
            await self.metadata.confirm_journal_gc(row['journal'],row['generation'],plan['directory'])
            collected.append(plan['directory'])
        return collected

    async def page(self, token, *, table='book_outputs', after=None, limit=100):
        if table not in {'book_outputs','fit_records','input_controls'} or type(limit) is not int or not 1<=limit<=1000:
            raise ValueError('bounded history page required')
        if after is not None and (len(after)!=4 or not all(isinstance(v,str) for v in after[:2])
                                 or not all(type(v) is int and v>=0 for v in after[2:])):
            raise ValueError('history cursor differs')
        cursor=tuple(after) if after else None
        batch_cursor=None;found=[];snapshot=None
        while True:
            page=await self.metadata.snapshot_page(token,after=batch_cursor,limit=32)
            snapshot=page['snapshot']
            for batch in page['batches']:
                rows=await self.read_parquet(batch)
                expected=table_page_rows(legacy_batch(batch),rows,table)
                observed=await self.work(self.target.read,snapshot['generation'],table,batch['batch_id'])
                if set(expected)!=set(observed):raise IntegrityError('snapshot CH content differs')
                for row in observed:
                    identity=(batch['run'],batch['shard'],row[2],row[3])
                    if cursor is not None and identity<=cursor:continue
                    value=json.loads(row[-1]);symbol=snapshot['filters'].get('symbol')
                    body=value['book'] if table=='book_outputs' else value['body'] if table=='fit_records' else value
                    actual=body.get('symbol') if table=='book_outputs' else body.get('request',{}).get('input',{}).get('symbol')
                    if symbol is not None and symbol!=actual:continue
                    found.append((identity,value))
                    if len(found)>limit:break
                if len(found)>limit:break
            if len(found)>limit or len(page['batches'])<32:break
            last=page['batches'][-1];batch_cursor=(last['run'],last['shard'],last['first_seq'])
        # Recheck the lease using PostgreSQL's clock after physical reads.
        await self.metadata.snapshot_page(token,limit=1)
        return dict(rows=[v for _,v in found[:limit]],after=list(found[limit-1][0]) if len(found)>limit else None)

    async def close(self):
        if self.closed:return
        error=None
        for writer,_ in tuple(self.writers.values()):
            try:await writer.close()
            except Exception as exc:error=exc
        self.writers.clear()
        try:
            if self.metadata:await self.metadata.close()
        finally:
            self.closed=True
            try:await asyncio.to_thread(self.io.shutdown,wait=True,cancel_futures=False)
            finally:
                if self.ownership:self.ownership.close()
        if error:raise error


class ObjectProof:
    def __init__(self,archive):self.archive=archive
    @asynccontextmanager
    async def pin(self,reference,batch):
        await self.archive.work(files.read_parquet,self.archive.root,reference,batch)
        yield reference


class ProjectionProof:
    def __init__(self,archive):self.archive=archive
    @asynccontextmanager
    async def pin(self,generation,batch):
        a=self.archive
        rows=await a.read_parquet(batch)
        tables=table_rows(legacy_batch(batch),rows)
        observed=await a.work(a.target.read_tables,generation,batch['batch_id'])
        hashes={}
        for table,wanted in tables.items():
            seen=observed[table]
            if set(wanted)!=set(seen):raise IntegrityError('ClickHouse readback does not match canonical rows')
            # Hash exact canonical payload tuples (date is encoded explicitly).
            hashes[table]=sha(canonical([(r[0],r[1].isoformat(),*r[2:]) for r in seen]))
        yield dict(replica_policy='local_verified',generation=generation,tables=hashes)
