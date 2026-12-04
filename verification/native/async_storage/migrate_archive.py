"""Stopped L2 catalog conversion. SQLite and mutable recovery stay in a private copy."""
import asyncio
from contextlib import ExitStack,closing
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory

from realtime.async_storage.archive import Archive
from realtime.async_storage.metadata import Receipt,Conflict,Backpressure,canonical
from realtime.async_storage.rotation import SetLock
from realtime.async_storage.files import safe_path
from realtime.fit_archive.history import table_rows
from realtime.fit_archive.records import batch_identity
from realtime.split_runtime.infra import ProcessOwner
from verification.native.sqlite_oracle.local import LocalArchive
from verification.native.async_storage.migrate_legacy import durable_marker

ROOT=Path(__file__).resolve().parents[3]


def inventory(root,max_bytes):
    root=Path(root).absolute();result={};size=0
    for path in root.rglob('*'):
        relative=path.relative_to(root).as_posix();safe_path(root,relative)
        if not path.is_file():continue
        size+=path.stat().st_size
        if len(result)>=100000 or size>max_bytes:raise Backpressure('legacy archive input quota')
        result[relative]=sha256(path.read_bytes()).hexdigest()
    if 'manifest.sqlite3' not in result:raise Conflict('legacy manifest missing')
    return result


def copy_source(source,destination,before,max_bytes):
    shutil.copytree(source,destination)
    if inventory(destination,max_bytes)!=before:raise Conflict('legacy archive changed while copying')
    local=LocalArchive(destination,reserve_bytes=0);local.recover()
    with local.connection() as db:
        streams=[dict(r) for r in db.execute('SELECT * FROM streams ORDER BY run,shard')]
        generations=[dict(r) for r in db.execute('SELECT * FROM generations ORDER BY name')]
        imports=[dict(r) for r in db.execute('SELECT * FROM imports ORDER BY generation,batch')]
        snapshots=[dict(r) for r in db.execute('SELECT * FROM snapshots ORDER BY token')]
        clock=db.execute('SELECT value FROM publication_clock WHERE singleton=1').fetchone()[0]
    batches=[dict(r) for r in local.batches()]
    if len(streams)>65536 or len(batches)>65536 or len(snapshots)>8192 or len(generations)>32:
        raise Backpressure('legacy archive catalog item quota')
    for row in streams:row['meta']=json.loads(row['meta'])
    for row in batches:row['gaps']=json.loads(row['gaps'])
    for row in snapshots:
        row['coverage']=json.loads(row['coverage']);row['filters']=json.loads(row['filters'])
    return local,dict(streams=streams,batches=batches,generations=generations,imports=imports,snapshots=snapshots,clock=clock)


async def retired(archive,batch,meta):
    """Persist an explicit expired-range tombstone, never fabricate old market rows."""
    key=meta['run'],meta['shard'];writer,_=archive.writers[key]
    body=canonical(dict(schema='qmt.migrated-expired-range.v1',legacy=batch,stream=meta))
    pos=await writer.append(batch['id'][:32],body,control=True)
    receipt=Receipt(batch['id'],'.'.join(key),archive.config.epoch,batch['first'],batch['last'],sha256(body).hexdigest(),len(body),
        dict(format='qmt.journal.v1',directory=writer.directory,position=pos),'local_durable')
    archive.proofs[receipt.receipt_id]=receipt
    try:
        await archive.metadata.register_receipt('receipt:'+receipt.receipt_id,receipt.receipt_id)
        await archive.metadata.manifest('manifest:'+batch['id'],batch_id=batch['id'],receipt_id=receipt.receipt_id,run=key[0],shard=key[1],
            first_seq=batch['first'],last_seq=batch['last'],row_count=batch['rows'],rows_sha256=batch['digest'],metadata=meta,gaps=batch['gaps'])
        async def apply(db):
            await db.execute('UPDATE qmt_storage.manifest SET retired=true,created_ns=$3 WHERE deployment=$1 AND batch_id=$2',
                archive.metadata.deployment,batch['id'],batch['created']*1000000000)
            await archive.metadata.release_payloads(db,[receipt.receipt_id])
            return dict(retired=batch['id'])
        await archive.metadata._operation('migration-retired:'+batch['id'],'migration_retired',batch,apply)
        archive.stream_cursors[key]=dict(metadata=meta,durable=batch['last'],sealed=False)
    finally:archive.proofs.pop(receipt.receipt_id,None)


async def install_catalog(archive,document,local,token):
    metadata=archive.metadata;dep=metadata.deployment
    batches={b['id']:b for b in document['batches']};streams={(s['run'],s['shard']):s for s in document['streams']}
    for generation in document['generations']:
        await archive.work(archive.target.create,generation['name'])
        await metadata.generation('migration-gen:'+token+':'+generation['name'],generation['name'])
    proofs={}
    for row in document['imports']:
        if row['batch'] not in batches:raise Conflict('legacy import references absent batch')
        batch=batches[row['batch']]
        if row['status']=='QUERYABLE' and not batch['expired']:
            rows=await archive.work(local.read_local,batch)
            wanted=table_rows(batch,rows)
            for table,values in wanted.items():
                seen=set(await archive.work(archive.target.read,row['generation'],table,batch['id']))
                if seen-set(values):raise Conflict('legacy CH generation has conflicting rows')
                await archive.work(archive.target.write,row['generation'],table,[v for v in values if v not in seen])
                if set(await archive.work(archive.target.read,row['generation'],table,batch['id']))!=set(values):
                    raise Conflict('legacy CH readback incomplete')
            proofs[(row['generation'],row['batch'])]=dict(scope='offline_local_readback',rows_sha256=batch['digest'])
        if row['status'] not in {'PENDING','INGESTING','VERIFIED','QUERYABLE','QUARANTINED'}:
            raise Conflict('legacy import state unknown')
    async def apply(db):
        if await db.fetchval('SELECT count(*) FROM qmt_storage.manifest WHERE deployment=$1',dep)!=len(batches):
            raise Conflict('new catalog contains additional ranges')
        for batch in batches.values():
            current=await db.fetchrow('SELECT * FROM qmt_storage.manifest WHERE deployment=$1 AND batch_id=$2',dep,batch['id'])
            if (current is None or current['rows_sha256'].hex()!=batch['digest'] or current['retired']!=bool(batch['expired'])
                or current['row_count']!=batch['rows']):raise Conflict('legacy/new manifest reconciliation differs')
            await db.execute('UPDATE qmt_storage.manifest SET created_ns=$3 WHERE deployment=$1 AND batch_id=$2',dep,batch['id'],batch['created']*1000000000)
        for row in document['imports']:
            if row['published'] is not None and (row['published']<=0 or row['published']>document['clock']):raise Conflict('legacy publication cut differs')
            await db.execute('INSERT INTO qmt_storage.imports(deployment,generation,batch_id,status,publication,replica_proof,error) '
                'VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(deployment,generation,batch_id) DO UPDATE '
                'SET status=excluded.status,publication=excluded.publication,replica_proof=excluded.replica_proof,error=excluded.error',
                dep,row['generation'],row['batch'],row['status'],row['published'],proofs.get((row['generation'],row['batch'])),row['error'])
        await db.execute('UPDATE qmt_storage.publication_clock SET value=$2 WHERE deployment=$1',dep,document['clock'])
        await db.execute('UPDATE qmt_storage.generations SET active=false WHERE deployment=$1',dep)
        active=[g['name'] for g in document['generations'] if g['active']]
        if len(active)>1:raise Conflict('multiple legacy active generations')
        if active:await db.execute('UPDATE qmt_storage.generations SET active=true WHERE deployment=$1 AND name=$2',dep,active[0])
        for snap in document['snapshots']:
            await db.execute('INSERT INTO qmt_storage.snapshots VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING',
                dep,snap['token'],snap['generation'],snap['publication'],snap['filters'],snap['coverage'],snap['expires']*1000000000)
            pins=[]
            for coverage in snap['coverage']:
                key=coverage['stream']['run'],coverage['stream']['shard']
                if key not in streams or streams[key]['meta']!=coverage['stream']:raise Conflict('legacy snapshot stream identity differs')
                for batch in batches.values():
                    if (batch['run'],batch['shard'])!=key or batch['expired'] or batch['last']>coverage['queryable_prefix']:continue
                    imp=next((r for r in document['imports'] if r['batch']==batch['id'] and r['generation']==snap['generation']),None)
                    if imp is None or imp['status']!='QUERYABLE' or imp['published']>snap['publication']:
                        raise Conflict('legacy snapshot range is not verified at its original cut')
                    pins.append((dep,snap['token'],batch['id']))
            if pins:await db.executemany('INSERT INTO qmt_storage.snapshot_batches VALUES($1,$2,$3) ON CONFLICT DO NOTHING',pins)
        return dict(token=token,batches=len(batches),snapshots=len(document['snapshots']),status='PASS_SYNTHETIC_OR_SUPPLIED_SOURCE')
    return (await metadata._operation('archive-migration-final:'+token,'archive_migration_finalize',document,apply)).value


async def migrate_archive(settings,*,source_root,owner_root,target,writers_stopped,max_bytes=128*1024*1024,fault=None):
    if writers_stopped is not True:raise Conflict('stopped L2 writers required')
    owners=ExitStack();archive=None;lock=None
    try:
        for lane in ('l1','l2'):owners.enter_context(closing(ProcessOwner(Path(owner_root),lane)))
    except BaseException:owners.close();raise
    source_root=Path(source_root).absolute();destination=Path(settings['root']).absolute()
    if source_root==destination or source_root in destination.parents or destination in source_root.parents:
        owners.close();raise Conflict('legacy and new archive roots must be disjoint')
    try:
        before=await asyncio.to_thread(inventory,source_root,max_bytes)
        token=sha256(canonical(before)).hexdigest()
        destination.mkdir(parents=True,exist_ok=True)
        lock=await asyncio.to_thread(SetLock,destination/'.migration-owner')
        with TemporaryDirectory(prefix='qmt-as5-migration-',dir=ROOT/'build') as scratch:
            if Path(scratch).resolve().parent!=(ROOT/'build').resolve():raise Conflict('private migration scratch escaped workspace')
            local,document=await asyncio.to_thread(copy_source,source_root,Path(scratch)/'legacy',before,max_bytes)
            archive=await Archive.open(**settings,target=target,migration_token=token)
            prior=await archive.metadata.reconcile('archive-migration-final:'+token)
            if prior is not None:
                marker=destination/'.qmt-migration-incomplete'
                if marker.exists():marker.unlink()
                return prior.value
            durable_marker(destination,token)
            for source in document['streams']:
                meta=source['meta']
                known,_=await archive.metadata.stream_range(source['run'],source['shard'],1,max(1,source['durable']))
                if known and known['sealed']:
                    if not source['sealed'] or known['durable']!=source['durable'] or known['metadata']!=meta:
                        raise Conflict('sealed target stream differs from legacy source')
                    continue
                await archive.start_stream(meta)
                for batch in document['batches']:
                    if (batch['run'],batch['shard'])!=(source['run'],source['shard']):continue
                    state,existing=await archive.metadata.stream_range(batch['run'],batch['shard'],batch['first'],batch['last'])
                    if existing:continue
                    if batch['expired']:await retired(archive,batch,meta)
                    else:
                        rows=await archive.work(local.read_local,batch)
                        if await archive.append(rows)!=batch['id']:raise Conflict('legacy batch identity changed')
                        await archive.archive_batch(batch['id'])
                    if fault:await fault('after_batch')
                current,_=await archive.metadata.stream_range(source['run'],source['shard'],1,max(1,source['durable']))
                if current is None and source['durable']!=0 or current and current['durable']!=source['durable']:
                    raise Conflict('legacy stream durable prefix differs')
                if source['sealed'] and not (current and current['sealed']):await archive.seal(meta,source['durable'])
            report=await install_catalog(archive,document,local,token)
            if await asyncio.to_thread(inventory,source_root,max_bytes)!=before:raise Conflict('legacy archive changed during conversion')
            if fault:await fault('before_finalize')
            (destination/'.qmt-migration-incomplete').unlink()
            return report
    finally:
        try:
            if archive:await archive.close()
        finally:
            if lock:lock.close()
            owners.close()


def main():
    import argparse
    from realtime.fit_archive.history import ClickHouse
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest',type=Path,required=True);parser.add_argument('--writers-stopped',action='store_true')
    args=parser.parse_args()
    if args.manifest.stat().st_size>65536:raise ValueError('bounded archive migration manifest required')
    value=json.loads(args.manifest.read_bytes())
    if set(value)!={'schema','source_root','owner_root','target','clickhouse'} or value['schema']!='qmt.legacy-l2-input.v1':
        raise ValueError('explicit legacy L2 migration manifest required')
    target=ClickHouse(**value['clickhouse'],username=os.environ['QMT_MIGRATION_CH_USER'],password=os.environ['QMT_MIGRATION_CH_PASSWORD'])
    try:
        settings=dict(value['target'],dsn=os.environ['QMT_STORAGE_DSN'])
        report=asyncio.run(migrate_archive(settings,source_root=value['source_root'],owner_root=value['owner_root'],target=target,
            writers_stopped=args.writers_stopped))
        print(json.dumps(report))
    finally:target.close()


if __name__=='__main__':main()
