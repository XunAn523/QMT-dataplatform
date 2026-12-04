"""Stopped-lane native/PG audit review with exact ClickHouse confirmation."""
import argparse
import json
import os
from pathlib import Path
import re
from contextlib import ExitStack,closing

from realtime.async_storage.audit_thread import ThreadAuditLog
from realtime.async_storage.audit import hashed
from realtime.split_runtime.infra import ProcessOwner
from realtime.split_runtime.storage import RealtimeStorage,SplitClickHouseBackend


def load(path):
    path=Path(path)
    if path.stat().st_size>65536:raise ValueError('bounded audit administration manifest required')
    value=json.loads(path.read_bytes())
    if set(value)-{'loss_storage'}!={'schema','owner_root','storage','clickhouse_config','database'} or value['schema']!='qmt.async-audit-admin.v1':
        raise ValueError('explicit native/PG audit administration manifest required')
    if set(value['storage'])!={'root','dll','deployment','profile'}:raise ValueError('explicit audit store identity required')
    return value


def review_one(config,*,lane,incident_id,reviewer,clear=False):
    if config.get('schema')!='qmt.async-audit-admin.v1':raise ValueError('legacy audit review requires migration before administration')
    if lane not in {'l1','l2'} or not re.fullmatch('[0-9a-f]{32,64}',incident_id):raise ValueError('exact audit identity required')
    settings=dict(config['storage'],dsn=os.environ['QMT_STORAGE_DSN'])
    owners=ExitStack();log=None
    try:roles={role:owners.enter_context(closing(ProcessOwner(Path(config['owner_root']),role))) for role in ('l1','l2')}
    except BaseException:owners.close();raise
    owner=roles[lane]
    try:
        owner.async_storage_settings=settings
        log=ThreadAuditLog(owner)
        credentials=json.loads(Path(config['clickhouse_config']).read_bytes())
        backend=SplitClickHouseBackend(endpoint=credentials['url'],database=config['database'],
            credentials=lambda:(credentials['usr'],credentials['pwd']),timeout_seconds=3)
        storage=RealtimeStorage(backend,owner)
        row=log.get(incident_id)
        if row is None:
            response=backend._query(f'SELECT DISTINCT * FROM {backend._database}.{lane}_exceptions '
                'WHERE incident_id={id:String} LIMIT 8 FORMAT JSONEachRow',{'param_id':incident_id})
            rows=[json.loads(line) for line in response.splitlines() if line]
            for candidate in rows:
                for key in ('recorded_at_utc_ns','reviewed','reviewed_at_utc_ns'):
                    if isinstance(candidate[key],str):candidate[key]=int(candidate[key])
                if candidate['incident_id']!=incident_id or hashed(candidate)!=candidate:raise ValueError('audit readback checksum differs')
            if not rows:raise ValueError('unknown incident')
            rows.sort(key=lambda r:(r['incident_state']=='APPLIED',r['reviewed_at_utc_ns'] or 0),reverse=True)
            row=log.import_row(rows[0])
        details=json.loads(row['details'])
        loss_clear=clear and lane=='l1' and isinstance(details,dict) and {'session_id','generation','loss'}<=set(details)
        if loss_clear and 'loss_storage' not in config:raise ValueError('explicit joined native loss store required for clearing this incident')
        row=log.review(incident_id,reviewer)
        if storage.write('exception:review',dict(lane=lane,row=row))!='CONFIRMED':
            raise RuntimeError('review remains durably pending until exact ClickHouse confirmation')
        log.confirm(row)
        if clear:
            if loss_clear:clear_loss(config['loss_storage'],owner,incident_id,row)
            backend._query(f'ALTER TABLE {backend._database}.{lane}_exceptions DELETE WHERE incident_id={{id:String}} SETTINGS mutations_sync=2',
                {'param_id':incident_id})
            count=backend._query(f'SELECT count() FROM {backend._database}.{lane}_exceptions WHERE incident_id={{id:String}} FORMAT TabSeparated',
                {'param_id':incident_id})
            if int(count.strip())!=0:raise RuntimeError('ClickHouse deletion is not confirmed')
            log.clear_reviewed(incident_id)
        return dict(incident_id=incident_id,reviewed=True,cleared=clear)
    finally:
        try:
            if log:log.close()
        finally:owners.close()


def clear_loss(settings,owner,incident_id,proof):
    import asyncio
    from hashlib import sha256
    from realtime.async_storage.events import EventStore
    from realtime.async_storage.loss import L1LossSpool
    from realtime.async_storage.continuation import Continuation
    from realtime.async_storage.metadata import canonical,Backpressure
    details=json.loads(proof['details']);identity=(details['session_id'],details['generation'])
    async def run():
        store=await EventStore.open(**settings,dsn=os.environ['QMT_STORAGE_DSN']);c=Continuation()
        try:
            async with store.metadata._transaction() as db:
                names=await db.fetch("SELECT namespace FROM qmt_storage.event_heads WHERE deployment=$1 AND namespace LIKE 'loss:%' LIMIT 129",
                    store.metadata.deployment)
            if len(names)>128:raise Backpressure('loss review namespace quota')
            found=[]
            for row in names:
                base=await store.metadata.event_base(row['namespace'])
                page=await store.metadata.event_page(row['namespace'],limit=1) if not base else []
                body=await store.read_snapshot(base) if base else await store.read_receipt(page[0])
                value=json.loads(body)['identity']
                if (value['session'],value['generation'])==identity:found.append(row['namespace'].removeprefix('loss:'))
            if not found:found=['l1-exception-spool-'+sha256(canonical(identity)).hexdigest()[:24]]
            def apply():
                for name in found:
                    spool=L1LossSpool(store,c,root=owner.root/name,session_id=identity[0],generation=identity[1],fence=owner,
                        max_records=100000,max_payload_bytes=8*1024*1024,max_disk_bytes=32*1024*1024,min_free_bytes=0)
                    spool.clear_reviewed(incident_id,proof);spool.close()
            await c.run(apply)
        finally:await store.close()
    asyncio.run(run())


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config',required=True);parser.add_argument('--lane',choices=('l1','l2'),required=True)
    parser.add_argument('--incident-id',required=True);parser.add_argument('--reviewer',required=True)
    parser.add_argument('--clear-reviewed',action='store_true');args=parser.parse_args(argv)
    print(json.dumps(review_one(load(args.config),lane=args.lane,incident_id=args.incident_id,reviewer=args.reviewer,clear=args.clear_reviewed)))


if __name__=='__main__':main()
