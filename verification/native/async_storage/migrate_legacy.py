"""Offline SQLite reader, intentionally excluded from production packages.

Requires the old lane's ProcessOwner lock for the entire export/import. It
never opens the old DB writable. New storage has no SQLite fallback path.
"""
import asyncio
import base64
from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3

from realtime.async_storage.events import EventStore
from realtime.async_storage.metadata import Conflict,Backpressure,DecisionKey,canonical
from realtime.async_storage.files import safe_path,durable_move
from realtime.split_runtime.infra import ProcessOwner

MAX_BYTES=128*1024*1024
MAX_ROWS=1000000


def fingerprint(path):
    found={}
    for suffix in ('','-wal','-shm','-journal'):
        p=safe_path(path.parent,path.name+suffix)
        if p.exists():
            if p.stat().st_size>MAX_BYTES:raise Backpressure('legacy source byte quota')
            found[p.name]=sha256(p.read_bytes()).hexdigest()
    if path.name not in found:raise Conflict('legacy source missing')
    return found


@contextmanager
def source(path,tables):
    path=Path(path).absolute();before=fingerprint(path)
    db=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)
    try:
        db.execute('PRAGMA query_only=ON');db.execute('BEGIN')
        if db.execute('PRAGMA integrity_check').fetchall()!=[('ok',)]:raise Conflict('legacy integrity check failed')
        actual={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if actual!=set(tables):raise Conflict('legacy schema tables differ')
        result={};size=0;count=0
        for table,columns in tables.items():
            if tuple(r[1] for r in db.execute('PRAGMA table_info('+table+')'))!=tuple(columns):
                raise Conflict('legacy schema columns differ: '+table)
            rows=[]
            for row in db.execute('SELECT * FROM '+table):
                size+=sum(len(v) if isinstance(v,(str,bytes)) else 16 for v in row);count+=1
                if size>MAX_BYTES or count>MAX_ROWS:raise Backpressure('legacy row/byte quota')
                rows.append(tuple(row))
            result[table]=rows
        yield result
    finally:
        db.close()
        if fingerprint(path)!=before:raise Conflict('legacy source changed during offline migration')


def checked_json(body,digest):
    if not isinstance(body,bytes) or sha256(body).hexdigest()!=digest:raise Conflict('legacy checksum differs')
    value=json.loads(body)
    if canonical(value)!=body:raise Conflict('legacy canonical payload differs')
    return value


def session_document(path,day,lane):
    with source(path,dict(meta=('k','v','h'),decisions=('k',),outbox=('k','v','h'))) as rows:
        state={k:checked_json(v,h) for k,v,h in rows['meta']}
        if state.get('identity')!=dict(schema='split-session.v1',day=day,lane=lane):raise Conflict('legacy session identity differs')
        decisions=[json.loads(k) for k, in rows['decisions']]
        for key in decisions:
            DecisionKey(**key).validate()
            if key['trading_date']!=day:raise Conflict('legacy publication day differs')
        return dict(kind='session',namespace='session:'+lane+':'+day,state=state,
                    pending={k:checked_json(v,h) for k,v,h in rows['outbox']},decisions=decisions)


def loss_document(path,marker):
    if marker.get('schema')!='l1-exception-spool.v3':raise Conflict('legacy loss format')
    with source(path,dict(incidents=('incident_id','recorded_at_utc_ns','payload','state','synced_state'))) as rows:
        changes=[]
        for key,recorded,payload,state,synced in rows['incidents']:
            value=json.loads(payload)
            if (sha256(payload.encode()).hexdigest()!=key or state not in ('PLANNED','APPLIED') or synced not in ('','PLANNED','APPLIED')
                or (value['session_id'],value['generation'])!=(marker['session_id'],marker['generation'])):
                raise Conflict('legacy loss identity/state differs')
            changes.append(['incidents',[key],True,dict(payload=payload,recorded=recorded,state=state,synced=synced)])
        return dict(kind='delta',namespace='loss:'+path.parent.name,identity=dict(schema='qmt.l1.loss.v1',
            session=marker['session_id'],generation=marker['generation']),snapshot=True,changes=changes)


def wal_document(path,marker):
    if marker.get('schema')!='l1-minute-wal.v4':raise Conflict('legacy WAL format')
    tables=dict(state=('id','watermark'),facts=('symbol','generation','sequence','source_time_ns','minute','payload'),
        commits=('symbol','minute','last_sequence','input_sha256','bar_sha256'),loss_receipts=('incident_id',),
        auction_checkpoint=('symbol','last_sequence','payload','payload_sha256'),auction_consumed=('symbol','sequence','payload_sha256'))
    with source(path,tables) as rows:
        from realtime.intraday_quote_bars.two_minute_buffer import L1Fact,_fact_minute
        from realtime.intraday_quote_bars.l1_input_stage import decode_buffered_l1
        changes=[];watermark=next((r[1] for r in rows['state'] if r[0]==1),None)
        if len(rows['state'])>1:raise Conflict('legacy watermark differs')
        if watermark is not None:changes.append(['state',['watermark'],True,watermark])
        for symbol,generation,sequence,at,minute,payload in rows['facts']:
            fact=L1Fact(symbol,generation,sequence,at,payload);raw=decode_buffered_l1(fact)
            if (symbol not in marker['symbols'] or generation!=marker['generation']
                or (raw.source_session_id,raw.source_generation)!=(marker['session_id'],marker['generation'])
                or minute!=_fact_minute(at) or watermark is None or minute not in (watermark-1,watermark)):
                raise Conflict('legacy fact source/window differs')
            changes.append(['facts',[symbol,sequence],True,[symbol,generation,sequence,at,base64.b64encode(payload).decode()]])
        for symbol,minute,last,input_sha,bar_sha in rows['commits']:
            changes.append(['commits',[symbol,minute],True,[last,input_sha,bar_sha]])
        for key, in rows['loss_receipts']:changes.append(['receipts',[key],True,True])
        for symbol,last,payload,digest in rows['auction_checkpoint']:
            if sha256(payload.encode()).hexdigest()!=digest:raise Conflict('legacy auction checksum differs')
            changes.append(['auction',[symbol],True,[last,payload,digest]])
        for symbol,seq,digest in rows['auction_consumed']:changes.append(['consumed',[symbol,seq],True,digest])
        return dict(kind='delta',namespace='wal:'+path.parent.parent.name+':'+path.parent.name,identity=dict(
            schema='qmt.l1.wal.v1',session=marker['session_id'],generation=marker['generation'],symbols=sorted(marker['symbols'])),
            snapshot=True,changes=changes)


def audit_document(paths,lane,*,budgets=()):
    from realtime.async_storage.audit import hashed
    incidents={};versions={};reviews={};cleared={};tasks={};meta={};totals={};reservations={}
    for path in paths:
        path=Path(path)
        with sqlite3.connect(path.as_uri()+'?mode=ro',uri=True) as probe:
            names={r[0] for r in probe.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        tables=dict(incidents=('id','v','reviewed','synced'),reviews=('id','reviewer','action','at_ns','content_sha256'))
        if names=={'delivery_tasks','delivery_meta'}:tables={}
        if names-set(tables)=={'delivery_tasks','delivery_meta'}:
            tables.update(delivery_tasks=('k','h','v','at_ns'),delivery_meta=('k','v'))
        with source(path,tables) as rows:
            for identity,body,reviewed,synced in rows.get('incidents',[]):
                value=json.loads(body)
                if value['incident_id']!=identity or hashed(value)!=value or value['reviewed']!=reviewed or synced not in (0,1):
                    raise Conflict('legacy audit checksum/version differs')
                versions[(identity,'LEGACY_VERSION',value['content_sha256'])]=dict(value=value,synced=bool(synced))
                old=incidents.get((identity,))
                if old and old['value']!=value:
                    before,after=old['value'],value
                    # Distinct unreviewed versions must be one monotonic
                    # aggregate prefix, never an unrelated overwritten event.
                    if not before['reviewed'] and not value['reviewed']:
                        a,b=json.loads(before['details']),json.loads(value['details'])
                        if (not all(before[k]==value[k] for k in ('trading_date','symbol','code'))
                            or a.get('first_at_utc_ns')!=b.get('first_at_utc_ns') or a.get('first_details')!=b.get('first_details')
                            or 'occurrences' not in a or 'occurrences' not in b):raise Conflict('legacy audit cumulative identity differs')
                        if (a['occurrences'],a['last_at_utc_ns'])>(b['occurrences'],b['last_at_utc_ns']):continue
                    elif (before['reviewed'],before['reviewed_at_utc_ns'] or 0)>(value['reviewed'],value['reviewed_at_utc_ns'] or 0):continue
                incidents[(identity,)]=dict(value=value,synced=bool(synced))
            for identity,reviewer,action,at,digest in rows.get('reviews',[]):
                if action not in {'REVIEW','CLEAR'}:raise Conflict('legacy audit review action differs')
                key=(identity,action,str(at));value=dict(reviewer=reviewer,at_ns=at,content_sha256=digest)
                if key in reviews and reviews[key]!=value:raise Conflict('legacy review identity conflict')
                reviews[key]=value
                if action=='CLEAR':cleared[(identity,)]=dict(reviewer=reviewer,sha256=digest)
            for key,digest,body,at in rows.get('delivery_tasks',[]):
                if sha256(body).hexdigest()!=digest or type(at) is not int or not 0<=at<2**63:raise Conflict('legacy delivery checksum/time differs')
                tasks[(key,digest)]=dict(body=base64.b64encode(body).decode(),bytes=len(body),at_ns=at)
            for key,body in rows.get('delivery_meta',[]):
                value=json.loads(body)
                if (key,) in meta and meta[(key,)]!=value:raise Conflict('legacy delivery metadata needs explicit reconciliation')
                meta[(key,)]=value
    for path,day in budgets:
        with source(Path(path),dict(totals=('k','v'),reservations=('id','size'))) as rows:
            values=dict(rows['totals'])
            if set(values)!={'reserved_bytes','reserved_records','rejected_records'} or any(type(v) is not int or v<0 for v in values.values()):
                raise Conflict('legacy daily budget totals differ')
            if sum(size for _,size in rows['reservations'])>values['reserved_bytes'] or len(rows['reservations'])>values['reserved_records']:
                raise Conflict('legacy budget reservations exceed totals')
            totals[(day,)]=values
            reservations.update(((day,identity),size) for identity,size in rows['reservations'])
    for identity in cleared:incidents.pop(identity,None)
    reviews.update(versions)
    changes=[]
    for table,values in (('incidents',incidents),('reviews',reviews),('cleared',cleared),('tasks',tasks),('meta',meta),
                         ('budgets',totals),('reservations',reservations)):
        changes.extend([table,list(key),True,value] for key,value in sorted(values.items()))
    return dict(kind='delta',namespace='audit:'+lane,identity=dict(schema='qmt.audit.v1',lane=lane),snapshot=True,changes=changes)


def durable_marker(root,token):
    root=Path(root);path=safe_path(root,'.qmt-migration-incomplete')
    if path.exists():
        if path.read_text('ascii')!=token:raise Conflict('another migration owns the target')
        return
    tmp=path.with_suffix('.tmp')
    with tmp.open('xb') as handle:handle.write(token.encode('ascii'));handle.flush();os.fsync(handle.fileno())
    durable_move(tmp,path)


async def import_document(store,document,*,fault=None,bundle_token=None):
    token=sha256(canonical(document)).hexdigest()
    # Final marker is immutable, so a retry after success performs reconciliation
    # instead of importing again or granting a publication key a second time.
    durable_marker(store.root,bundle_token or token)
    namespace=document['namespace']
    if document['kind']=='delta':
        body=canonical({k:v for k,v in document.items() if k not in ('kind','namespace')})
        pending=canonical(dict(identity=document['identity'],snapshot=True,changes=[],migration_pending=token))
        head=await store.head(namespace)
        if head['revision']:
            seen=[];await store.restore(namespace,seen.append)
            if seen not in ([body],[pending]):raise Conflict('target delta namespace differs from legacy snapshot')
        else:
            await store.append(namespace,pending,control=True)
            if fault:await fault('after_payload')
            seen=[pending]
        if seen==[pending]:
            await store.compact(namespace,body)
        count=len(document['changes'])
    elif document['kind']=='session':
        state=document['state'];pending=document['pending'];decisions=document['decisions']
        old={};after=''
        while page:=await store.metadata.state_page(namespace,after=after):
            old.update((r['key'],r['payload']) for r in page);after=page[-1]['key']
        if any(k not in state or canonical(state[k])!=v for k,v in old.items()):raise Conflict('target session state differs')
        missing=[(k,1,canonical(v)) for k,v in state.items() if k not in old]
        for i in range(0,len(missing),64):
            await store.metadata.state_batch('migration-state:'+token+':'+str(i),namespace,missing[i:i+64])
        current={};after=''
        while page:=await store.metadata.outbox_page(namespace,after=after,limit=128):
            current.update((r['key'],r) for r in page);after=page[-1]['key']
        if set(current)-set(pending):raise Conflict('target has additional pending tasks')
        for key,value in sorted(pending.items()):
            body=canonical(value)
            existing=current.get(key)
            if existing:
                receipt=await store.metadata.receipt_view(existing['receipt_id'])
                if await store.read_receipt(receipt)!=body:raise Conflict('target outbox content differs')
            else:
                receipt=await store.append('migration-outbox',body,recovery=False)
                await store.metadata.session_commit('migration-outbox:'+token+':'+sha256(key.encode()).hexdigest(),namespace,[],
                    [(key,1,receipt.receipt_id,{})],[])
        for i in range(0,len(decisions),5):
            from datetime import date
            keys=[]
            async with store.metadata._transaction() as db:
                for key in decisions[i:i+5]:
                    used=await db.fetchval('SELECT 1 FROM qmt_storage.decisions WHERE deployment=$1 AND trading_date=$2 '
                        'AND symbol=$3 AND period=$4 AND label_ns=$5',store.metadata.deployment,
                        date.fromisoformat(key['trading_date']),key['symbol'],key['period'],key['label_ns'])
                    if not used:keys.append(DecisionKey(**key))
            if not keys:continue
            body=canonical(decisions[i:i+5])
            receipt=await store.append('migration-decisions',body,control=True,recovery=False)
            await store.metadata.reserve('migration-decisions:'+token+':'+str(i),keys,receipt.receipt_id,receipt.payload_sha256)
        if fault:await fault('after_payload')
        count=len(state)+len(pending)+len(decisions)
    else:raise ValueError('unknown legacy document')
    return dict(token=token,namespace=namespace,records=count,status='VERIFIED_NEEDS_OFFLINE_FINALIZE')


async def migrate_l1(settings,*,source_root,lane,day,inputs,writers_stopped,fault=None):
    """One lane, one immutable conversion bundle; do not emit during conversion."""
    if writers_stopped is not True:raise Conflict('old lane must be stopped')
    owner=ProcessOwner(Path(source_root),lane);store=None
    try:
        documents=[];audit_paths=[];budget_paths=[]
        for kind,path in inputs:
            if kind not in {'session','wal','loss','audit','budget'}:raise ValueError('supported legacy kind required')
            path=Path(path).absolute();safe_path(Path(source_root),path.relative_to(source_root).as_posix())
            if kind=='audit':audit_paths.append(path)
            elif kind=='budget':budget_paths.append((path,day))
            elif kind=='session':documents.append(session_document(path,day,lane))
            else:
                marker=json.loads(safe_path(path.parent,'ownership.json').read_bytes())
                documents.append((loss_document if kind=='loss' else wal_document)(path,marker))
        if audit_paths or budget_paths:documents.append(audit_document(audit_paths,lane,budgets=budget_paths))
        token=sha256(canonical(documents)).hexdigest();root=Path(settings['root'])
        marker=root/'.qmt-migration-incomplete'
        if marker.exists() and marker.read_text('ascii')!=token:raise Conflict('target migration input differs')
        store=await EventStore.open(**settings,migration_token=token)
        taskkey=lane+':'+day
        async with store.metadata._transaction() as db:
            prior=await db.fetchrow("SELECT payload,status FROM qmt_storage.tasks WHERE deployment=$1 AND kind='legacy-migration' AND key=$2",
                store.metadata.deployment,taskkey)
        if prior:
            if prior['payload']['token']!=token:raise Conflict('a different legacy bundle already owns this lane/day')
            if prior['status']=='CONFIRMED':
                if marker.exists():marker.unlink()
                return dict(prior['payload'],replayed=True)
        durable_marker(root,token)
        async def begin(db):
            await db.execute("INSERT INTO qmt_storage.tasks VALUES($1,'legacy-migration',$2,1,$3,'PLANNED',$4) ON CONFLICT DO NOTHING",
                store.metadata.deployment,taskkey,dict(token=token),bytes.fromhex(token))
            return dict(token=token)
        await store.metadata._operation('migration-begin:'+token,'migration_begin',dict(token=token,key=taskkey),begin)
        results=[]
        for document in documents:
            # Bundle marker stays installed until every namespace is reconciled.
            results.append(await _bundle_import(store,document,token,fault))
        if fault:await fault('before_finalize')
        report=dict(schema='qmt.legacy-l1-migration.v1',token=token,results=results,status='PASS_SYNTHETIC_OR_SUPPLIED_SOURCE')
        async def finish(db):
            await db.execute("UPDATE qmt_storage.tasks SET status='CONFIRMED',payload=$3 WHERE deployment=$1 AND kind='legacy-migration' AND key=$2",
                store.metadata.deployment,taskkey,report)
            return report
        await store.metadata._operation('migration-final:'+token,'migration_finish',report,finish)
        marker.unlink()
        if os.name!='nt':
            fd=os.open(root,os.O_RDONLY|os.O_DIRECTORY)
            try:os.fsync(fd)
            finally:os.close(fd)
        return report
    finally:
        if store:await store.close()
        owner.close()


async def _bundle_import(store,document,token,fault):
    # Import implementation checks the caller's bundle fence rather than a
    # different token for each constituent namespace.
    return await import_document(store,document,fault=fault,bundle_token=token)


def main():
    import argparse
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest',type=Path,required=True)
    parser.add_argument('--writers-stopped',action='store_true')
    args=parser.parse_args()
    if args.manifest.stat().st_size>65536:raise ValueError('migration manifest byte quota')
    manifest=json.loads(args.manifest.read_bytes())
    if set(manifest)!={'schema','source_root','lane','day','inputs','target'} or manifest['schema']!='qmt.legacy-l1-input.v1':
        raise ValueError('explicit legacy L1 migration manifest required')
    settings=manifest['target']
    if set(settings)!={'root','dll','deployment','profile'}:raise ValueError('target identity fields differ')
    settings['dsn']=os.environ['QMT_STORAGE_DSN']
    result=asyncio.run(migrate_l1(settings,source_root=Path(manifest['source_root']),lane=manifest['lane'],day=manifest['day'],
        inputs=manifest['inputs'],writers_stopped=args.writers_stopped))
    print(json.dumps(result,ensure_ascii=True))


if __name__=='__main__':main()
