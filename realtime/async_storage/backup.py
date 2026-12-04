"""Cold, fenced PG + immutable-file backup and empty-target restoration.

No credentials are written to artifacts. Restoration stays fenced until the
source DB is reachable, fenced and exactly matches the backup's frozen rows.
"""
import asyncio
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import ctypes
from uuid import uuid4

import asyncpg
from .metadata import Conflict,Backpressure,canonical
from .rotation import SetLock
from .files import safe_path,file_sha
from .files import durable_move
from .files import native_payload,read_parquet

CHUNK=1024*1024


def restore_marker(root,*,remove=False):
    path=Path(root)/'.qmt-restore-incomplete'
    if remove:path.unlink()
    else:
        with path.open('xb') as handle:
            handle.write(b'restore in progress');handle.flush();os.fsync(handle.fileno())
    if os.name!='nt':
        fd=os.open(root,os.O_RDONLY|os.O_DIRECTORY)
        try:os.fsync(fd)
        finally:os.close(fd)


def inventory(roots):
    found=[]
    for label,root in sorted(roots.items()):
        if not re.fullmatch(r'[A-Za-z0-9_.-]{1,96}',label):raise ValueError('bounded root label')
        root=Path(root).absolute()
        safe_path(root,'checkpoint-probe')
        for path in sorted(root.rglob('*')):
            relative=path.relative_to(root).as_posix()
            safe_path(root,relative)
            if not path.is_file():continue
            if path.name.endswith('.lock') or path.name.startswith('.qmt-restore-'):continue
            if not re.fullmatch(r'(?:.*/)?(?:segment-[0-9]{20}\.qjl|checkpoint-[ab]\.bin|[0-9a-f]{64}\.parquet)',relative):
                raise Conflict('unrecognized data file in backup root: '+relative)
            found.append(dict(root=label,path=relative,size=path.stat().st_size,sha256=file_sha(path)))
            if len(found)>100000:raise Backpressure('backup file-count bound')
    return found


def locks(roots):
    stack=ExitStack()
    try:
        for root in roots.values():
            if (Path(root)/'.archive-owner').exists():
                stack.enter_context(_closing(SetLock(Path(root)/'.archive-owner')))
            for path in sorted((Path(root)/'.journal-owners').glob('*')):
                stack.enter_context(_closing(SetLock(path)))
            for path in sorted(Path(root).rglob('owner.lock')):
                stack.enter_context(_closing(OwnerLease(path)))
            for parent in (Path(root),*Path(root).parents):
                if parent.name=='qmt-standalone':
                    for path in sorted((parent/'realtime-split').glob('*.lock')):
                        stack.enter_context(_closing(OwnerLease(path)))
                    break
        return stack
    except BaseException:
        stack.close();raise


class _closing:
    def __init__(self,value):self.value=value
    def __enter__(self):return self.value
    def __exit__(self,*args):self.value.close()


class OwnerLease:
    def __init__(self,path):
        self.file=None;self.handle=None
        if os.name=='nt':
            kernel=ctypes.WinDLL('kernel32',use_last_error=True)
            kernel.CreateFileW.argtypes=[ctypes.c_wchar_p,ctypes.c_uint32,ctypes.c_uint32,ctypes.c_void_p,
                                        ctypes.c_uint32,ctypes.c_uint32,ctypes.c_void_p]
            kernel.CreateFileW.restype=ctypes.c_void_p
            handle=kernel.CreateFileW(str(path),0xC0000000,0,None,3,0,None)
            if handle==ctypes.c_void_p(-1).value:raise Conflict('active process owns a source data or role lock')
            self.kernel,self.handle=kernel,handle
        else:
            import fcntl
            self.file=Path(path).open('r+b')
            try:fcntl.flock(self.file.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BaseException:
                self.file.close();raise Conflict('active process owns a source lock') from None
    def close(self):
        if self.file:self.file.close()
        if self.handle:
            self.kernel.CloseHandle.argtypes=[ctypes.c_void_p]
            self.kernel.CloseHandle(self.handle)
            self.handle=None


def copy_file(source,target):
    target.parent.mkdir(parents=True,exist_ok=True)
    with source.open('rb') as src,target.open('xb') as dst:
        while chunk:=src.read(CHUNK):dst.write(chunk)
        dst.flush();os.fsync(dst.fileno())


def write_manifest(output,manifest):
    temporary=output/'manifest.partial'
    with temporary.open('xb') as handle:
        handle.write(canonical(manifest));handle.flush();os.fsync(handle.fileno())
    durable_move(temporary,output/'manifest.json')


async def table_specs(db):
    names=await db.fetch("SELECT tablename FROM pg_tables WHERE schemaname='qmt_storage' ORDER BY tablename")
    if len(names)>64:raise Backpressure('backup table-count bound')
    result=[]
    for row in names:
        name=row['tablename']
        if not re.fullmatch('[a-z_]+',name):raise Conflict('unexpected storage table name')
        columns=await db.fetch("SELECT column_name FROM information_schema.columns WHERE table_schema='qmt_storage' "
                               'AND table_name=$1 ORDER BY ordinal_position',name)
        fields=[r['column_name'] for r in columns]
        if any(not re.fullmatch('[a-z_][a-z_0-9]*',c) for c in fields):raise Conflict('unexpected storage column name')
        if 'deployment' not in fields:raise Conflict('unscoped table requires explicit backup adapter')
        # Parent-first COPY order, including initially-deferred FKs.
        parents=await db.fetch("SELECT parent.relname FROM pg_constraint k JOIN pg_class child ON child.oid=k.conrelid "
            "JOIN pg_namespace ns ON ns.oid=child.relnamespace JOIN pg_class parent ON parent.oid=k.confrelid "
            "WHERE k.contype='f' AND ns.nspname='qmt_storage' AND child.relname=$1",name)
        result.append(dict(name=name,columns=fields,parents=sorted({r['relname'] for r in parents if r['relname']!=name})))
    ordered=[]
    while result:
        ready=[v for v in result if set(v['parents'])<={v['name'] for v in ordered}]
        if not ready:raise Conflict('unsupported cyclic restore dependency')
        for v in ready:ordered.append(v);result.remove(v)
    return ordered


async def table_digest(db,spec,deployments,output=None):
    # Ordering all columns through a stable text representation avoids nullable
    # JSON/bytea/date ordering differences while retaining binary column data.
    query='SELECT '+','.join('"'+c+'"' for c in spec['columns'])+' FROM qmt_storage.'+spec['name']+' t '
    query+='WHERE deployment=ANY($1) ORDER BY to_jsonb(t)::text'
    count=0;hasher=sha256()
    async def write(data):
        nonlocal count
        count+=len(data);hasher.update(data)
        if output is not None:await asyncio.to_thread(output.write,data)
    await db.copy_from_query(query,deployments,output=write,format='binary')
    return dict(size=count,sha256=hasher.hexdigest())


async def validate_recovery_roots(db,deployments,roots,mapping):
    """Every live native or Parquet reference must resolve in its deployment root."""
    journals=await db.fetch("SELECT deployment,directory,status FROM qmt_storage.journals WHERE deployment=ANY($1) "
        "AND status<>'COLLECTED' LIMIT 100001",list(deployments))
    records=await db.fetch('SELECT r.*,EXISTS(SELECT 1 FROM qmt_storage.manifest m WHERE m.deployment=r.deployment '
        'AND m.receipt_id=r.receipt_id AND m.object_reference IS NOT NULL) AS archived '
        'FROM qmt_storage.receipts r WHERE r.deployment=ANY($1) AND NOT r.released LIMIT 100001',list(deployments))
    objects=await db.fetch('SELECT * FROM qmt_storage.manifest WHERE deployment=ANY($1) AND NOT retired '
        'AND object_reference IS NOT NULL LIMIT 100001',list(deployments))
    if len(journals)>100000 or len(records)>100000 or len(objects)>100000:raise Backpressure('backup recovery reference quota')
    def verify():
        for row in journals:
            path=safe_path(roots[mapping[row['deployment']]],row['directory'])
            if not path.is_dir() and row['status']!='PLANNED':raise Conflict('backup omitted a live or unresolved native Journal directory')
        for record in records:
            if record['archived']:continue
            location=json.loads(record['location']) if isinstance(record['location'],str) else record['location']
            if location.get('format')!='qmt.journal.v1':raise Conflict('backup requires a qualified payload format')
            body=native_payload(roots[mapping[record['deployment']]],location)
            if len(body)!=record['payload_bytes'] or sha256(body).digest()!=record['payload_sha256']:
                raise Conflict('backup native receipt content differs')
        for record in objects:
            reference=json.loads(record['object_reference']) if isinstance(record['object_reference'],str) else record['object_reference']
            read_parquet(roots[mapping[record['deployment']]],reference,dict(record))
    await asyncio.to_thread(verify)


async def backup(dsn,deployments,roots,output,*,writers_stopped,max_bytes=512*1024*1024,deployment_roots=None):
    if writers_stopped is not True or not deployments or len(deployments)>32 or len(set(deployments))!=len(deployments):
        raise ValueError('explicit stopped-writer boundary and bounded deployments required')
    output=Path(output).absolute()
    if deployment_roots is not None:
        mapping=dict(deployment_roots)
        if set(mapping)!=set(deployments) or set(mapping.values())!=set(roots) or len(set(mapping.values()))!=len(mapping):
            raise Conflict('explicit deployment/root mapping must be complete and one-to-one')
    elif len(deployments)==len(roots)==1:mapping={deployments[0]:next(iter(roots))}
    elif set(deployments)==set(roots):mapping={dep:dep for dep in deployments}
    else:raise Conflict('multiple deployments require roots keyed by deployment identity')
    if output.exists():raise FileExistsError('backup requires a new directory')
    db=await asyncpg.connect(dsn)
    owned=None
    try:
        owned=await asyncio.to_thread(locks,roots)
        async with db.transaction():
            changed=await db.fetch('UPDATE qmt_storage.deployments SET maintenance=true WHERE deployment=ANY($1) RETURNING deployment',list(deployments))
            if {r['deployment'] for r in changed}!=set(deployments):raise Conflict('backup deployment missing')
        files=await asyncio.to_thread(inventory,roots)
        if sum(v['size'] for v in files)>max_bytes:raise Backpressure('backup file byte budget')
        await asyncio.to_thread(output.mkdir,parents=True)
        manifest=dict(format='qmt.async-backup.v1',deployments=sorted(deployments),roots=sorted(roots),files=files,tables=[],
                      deployment_roots=mapping,schema_sha256=sha256(await asyncio.to_thread(Path(__file__).with_name('schema.sql').read_bytes)).hexdigest(),source_fenced=True)
        manifest['postgres_major']=int(await db.fetchval("SELECT current_setting('server_version_num')"))//10000
        async with db.transaction(isolation='repeatable_read',readonly=True):
            await validate_recovery_roots(db,deployments,roots,mapping)
            for spec in await table_specs(db):
                path=output/'postgres'/(spec['name']+'.copy');await asyncio.to_thread(path.parent.mkdir,parents=True,exist_ok=True)
                with path.open('xb') as handle:
                    identity=await table_digest(db,spec,list(deployments),handle)
                    await asyncio.to_thread(handle.flush);await asyncio.to_thread(os.fsync,handle.fileno())
                spec.update(identity);manifest['tables'].append(spec)
                if sum(v['size'] for v in manifest['tables'])+sum(v['size'] for v in files)>max_bytes:
                    raise Backpressure('backup byte budget including PostgreSQL')
        for record in files:
            await asyncio.to_thread(copy_file,safe_path(roots[record['root']],record['path']),
                                    safe_path(output,'payload/'+record['root']+'/'+record['path']))
        if await asyncio.to_thread(inventory,roots)!=files:raise Conflict('source files changed during cold backup')
        await asyncio.to_thread(write_manifest,output,manifest)
        await asyncio.to_thread(verify_backup,output,max_bytes)
        return manifest
    finally:
        if owned:owned.close()
        await db.close()


def verify_backup(root,max_bytes=512*1024*1024):
    root=Path(root);path=safe_path(root,'manifest.json')
    if path.stat().st_size>16*1024*1024:raise Backpressure('backup manifest size')
    manifest=json.loads(path.read_bytes())
    if manifest['format']!='qmt.async-backup.v1' or len(manifest['files'])>100000 or len(manifest['tables'])>64:
        raise Conflict('backup format or item bounds')
    entries=[(f"payload/{r['root']}/{r['path']}",r) for r in manifest['files']]
    entries += [('postgres/'+r['name']+'.copy',r) for r in manifest['tables']]
    if sum(r['size'] for _,r in entries)>max_bytes:raise Backpressure('backup declared byte budget')
    for relative,record in entries:
        p=safe_path(root,relative)
        if p.stat().st_size!=record['size'] or file_sha(p)!=record['sha256']:raise Conflict('backup content missing or changed')
    return manifest


async def restore(dsn,backup_root,roots,*,source_dsn=None,activate=False,max_bytes=512*1024*1024):
    manifest=await asyncio.to_thread(verify_backup,backup_root,max_bytes)
    schema=await asyncio.to_thread(Path(__file__).with_name('schema.sql').read_bytes)
    if sha256(schema).hexdigest()!=manifest['schema_sha256']:raise Conflict('backup schema requires a versioned converter')
    if set(roots)!=set(manifest['roots']) or any(Path(p).exists() for p in roots.values()):
        raise Conflict('restore requires fresh exact target roots')
    db=await asyncpg.connect(dsn)
    try:
        if await db.fetchval("SELECT to_regnamespace('qmt_storage')") is not None:raise Conflict('restore database must be empty')
        if int(await db.fetchval("SELECT current_setting('server_version_num')"))//10000!=manifest['postgres_major']:
            raise Conflict('binary COPY restore requires the validated PostgreSQL major')
        if await db.fetchval("SELECT current_setting('fsync')")!='on':raise Conflict('fsync required for restored database')
        for path in roots.values():
            await asyncio.to_thread(Path(path).mkdir,parents=True)
            await asyncio.to_thread(restore_marker,path)
        for record in manifest['files']:
            await asyncio.to_thread(copy_file,safe_path(backup_root,'payload/'+record['root']+'/'+record['path']),
                                    safe_path(roots[record['root']],record['path']))
        async with db.transaction():
            await db.execute("SET LOCAL synchronous_commit='on'")
            await db.execute(schema.decode())
            expected=await table_specs(db)
            projection=lambda values:[(s['name'],s['columns'],s['parents']) for s in values]
            if projection(manifest['tables'])!=projection(expected):raise Conflict('backup table/column inventory differs from the frozen schema')
            for spec in manifest['tables']:
                if not re.fullmatch('[a-z_]+',spec['name']):raise Conflict('restore table identity')
                async def chunks(path=safe_path(backup_root,'postgres/'+spec['name']+'.copy')):
                    with path.open('rb') as source:
                        while data:=await asyncio.to_thread(source.read,CHUNK):yield data
                await db.copy_to_table(spec['name'],schema_name='qmt_storage',columns=spec['columns'],source=chunks(),format='binary')
            for spec in manifest['tables']:
                if await table_digest(db,spec,manifest['deployments'])!={k:spec[k] for k in ('size','sha256')}:
                    raise Conflict('restored PostgreSQL rows differ from backup')
            await validate_recovery_roots(db,manifest['deployments'],roots,manifest['deployment_roots'])
            if activate:
                if not source_dsn or source_dsn==dsn:raise Conflict('activation requires the separate fenced source database')
                original=await asyncpg.connect(source_dsn)
                try:
                    async with original.transaction():
                        await original.execute("SET LOCAL synchronous_commit='on'")
                        flags=await original.fetch('SELECT deployment,maintenance FROM qmt_storage.deployments WHERE deployment=ANY($1) ORDER BY deployment FOR UPDATE',manifest['deployments'])
                        if len(flags)!=len(manifest['deployments']) or not all(r['maintenance'] for r in flags):
                            raise Conflict('source database is not fenced')
                        if await original.fetchval('SELECT 1 FROM qmt_storage.restore_handoffs WHERE deployment=ANY($1) LIMIT 1',manifest['deployments']):
                            raise Conflict('source already delegated restoration; reconcile its existing target')
                        for spec in manifest['tables']:
                            if await table_digest(original,spec,manifest['deployments'])!={k:spec[k] for k in ('size','sha256')}:
                                raise Conflict('source changed since backup; reconcile new decisions before activation')
                        identity=uuid4().hex
                        digest=bytes.fromhex(await asyncio.to_thread(file_sha,safe_path(backup_root,'manifest.json')))
                        await original.executemany('INSERT INTO qmt_storage.restore_handoffs VALUES($1,$2,$3,\'PREPARING\')',
                            [(dep,digest,identity) for dep in manifest['deployments']])
                        receipt=canonical(dict(backup_sha256=digest.hex(),target_identity=identity))
                        await db.executemany("INSERT INTO qmt_storage.tasks VALUES($1,'restore-authority',$2,1,$3,'CONFIRMED',$4)",
                            [(dep,identity,receipt.decode(),sha256(receipt).digest()) for dep in manifest['deployments']])
                finally:await original.close()
                await db.execute('UPDATE qmt_storage.deployments SET maintenance=false WHERE deployment=ANY($1)',manifest['deployments'])
        for path in roots.values():await asyncio.to_thread(restore_marker,path,remove=True)
        return dict(restored=True,activated=activate,deployments=manifest['deployments'])
    finally:await db.close()


async def resume_source(dsn,backup_root,roots,*,writers_stopped,max_bytes=512*1024*1024):
    """Resume the unchanged backup source only if no restore target was delegated."""
    if writers_stopped is not True:raise Conflict('stopped source writers required')
    manifest=await asyncio.to_thread(verify_backup,backup_root,max_bytes)
    if set(roots)!=set(manifest['roots']):raise Conflict('source root inventory differs')
    owned=await asyncio.to_thread(locks,roots);db=None
    try:
        if await asyncio.to_thread(inventory,roots)!=manifest['files']:raise Conflict('source payloads changed since backup')
        db=await asyncpg.connect(dsn)
        async with db.transaction():
            await db.execute("SET LOCAL synchronous_commit='on'")
            flags=await db.fetch('SELECT deployment,maintenance FROM qmt_storage.deployments WHERE deployment=ANY($1) ORDER BY deployment FOR UPDATE',manifest['deployments'])
            if len(flags)!=len(manifest['deployments']) or not all(r['maintenance'] for r in flags):raise Conflict('source is not fenced')
            if await db.fetchval('SELECT 1 FROM qmt_storage.restore_handoffs WHERE deployment=ANY($1) LIMIT 1',manifest['deployments']):
                raise Conflict('restoration authority was delegated; source resume forbidden')
            for spec in manifest['tables']:
                if await table_digest(db,spec,manifest['deployments'])!={k:spec[k] for k in ('size','sha256')}:
                    raise Conflict('source rows differ from backup')
            await validate_recovery_roots(db,manifest['deployments'],roots,manifest['deployment_roots'])
            await db.execute('UPDATE qmt_storage.deployments SET maintenance=false WHERE deployment=ANY($1)',manifest['deployments'])
        return dict(resumed=True,deployments=manifest['deployments'])
    finally:
        if db:await db.close()
        owned.close()
