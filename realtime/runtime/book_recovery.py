"""Explicit cold recovery bundles for derived owners, never shared WAL rollback.

Caller must quiesce its private input, drain in-flight dispatch and retain its
ledger. Sealing permanently fences this worker from further process() calls.
No timeout promotion, automatic hot migration or production I/O is implemented.
"""
import hashlib
import json
import os
from pathlib import Path

from realtime.runtime.book_capacity import integer
from realtime.runtime.book_ledger import digest
from realtime.runtime.book_ownership import OwnerLease
from realtime.runtime.book_partition_worker import PartitionWorker
from realtime.streaming.l2_checkpoint import InMemoryL2CheckpointStore

LIMIT=64*1024**2


def seal_bundle(worker,path):
    if worker.failure or worker.recovery_sealed or worker.lease is None:
        raise ValueError('healthy_authoritative_unsealed_worker_required')
    worker.lease.guard()
    path=Path(path).absolute()
    if path.exists() or not path.parent.is_dir() or path.is_symlink() or any(p.is_symlink() for p in path.parents):
        raise ValueError('new_private_bundle_required')
    if worker.cursor and worker._source_epoch is None: raise ValueError('recovery_source_epoch_missing')
    documents=[[list(key),worker.fitter._checkpoint_document(state)]
               for key,state in sorted(worker.fitter._states.items())]
    body=dict(schema='book-cold-recovery.v1',route=worker.routes.sha256,partition=worker.partition,
        owner_epoch=worker.lease.epoch,cursor=worker.cursor,source_epoch=worker._source_epoch,states=documents)
    # Cold-only: bounded streaming encoding avoids a second full JSON buffer.
    worker.recovery_sealed=True
    hashed=hashlib.sha256();size=0
    with path.open('xb') as handle:
        for part in json.JSONEncoder(sort_keys=True,separators=(',',':'),allow_nan=False).iterencode(body):
            wire=part.encode();size+=len(wire)
            if size>LIMIT: raise ValueError('recovery_bundle_budget')
            handle.write(wire);hashed.update(wire)
        handle.flush();os.fsync(handle.fileno())
    if os.name=='posix':
        fd=os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY)
        try: os.fsync(fd)
        finally: os.close(fd)
    sha=hashed.hexdigest()
    worker.lease.seal(checkpoint_cursor=worker.cursor,checkpoint_sha256=sha)
    return dict(schema='book-cold-recovery-receipt.v1',path=str(path),sha256=sha,bytes=size,
                route=worker.routes.sha256,cursor=worker.cursor,owner_epoch=worker.lease.epoch,
                automatic_takeover_allowed=False)


def recover_worker(routes,path,*,expected_sha256,authority_root,partition,replica,
                   expected_previous_epoch,required_cursor,mode='counter'):
    digest(expected_sha256)
    path=Path(path)
    if path.is_symlink() or not path.is_file() or path.stat().st_size>LIMIT:
        raise ValueError('recovery_bundle_budget')
    with path.open('rb') as handle: raw=handle.read(LIMIT+1)
    if len(raw)>LIMIT or hashlib.sha256(raw).hexdigest()!=expected_sha256:
        raise ValueError('recovery_bundle_hash')
    body=json.loads(raw)
    fields={'schema','route','partition','owner_epoch','cursor','source_epoch','states'}
    if not isinstance(body,dict) or set(body)!=fields or body['schema']!='book-cold-recovery.v1':
        raise ValueError('recovery_bundle_fields')
    integer(body['partition'],'partition');integer(body['cursor'],'cursor')
    integer(body['owner_epoch'],'epoch',minimum=1);integer(required_cursor,'required_cursor')
    if (body['route'],body['partition'],body['owner_epoch'])!=(routes.sha256,partition,expected_previous_epoch):
        raise ValueError('recovery_bundle_identity')
    if body['cursor']<required_cursor: raise ValueError('recovery_cursor_not_caught_up')
    allowed={s for s,p in routes.assignment.items() if p==partition}
    rows=body['states'];epoch=body['source_epoch']
    if epoch is not None and (not isinstance(epoch,list) or len(epoch)!=3 or
        not isinstance(epoch[0],str) or not epoch[0] or not isinstance(epoch[1],str) or not epoch[1] or
        type(epoch[2]) is not int or epoch[2]<0):
        raise ValueError('recovery_bundle_source_epoch')
    if (not isinstance(rows,list) or len(rows)>2*max(1,len(allowed)) or
        (body['cursor']>0 and (not rows or not isinstance(epoch,list) or len(epoch)!=3))):
        raise ValueError('recovery_bundle_state_scope')
    store=InMemoryL2CheckpointStore();seen=set()
    for row in rows:
        if not isinstance(row,list) or len(row)!=2 or not isinstance(row[0],list) or len(row[0])!=3:
            raise ValueError('recovery_bundle_state_fields')
        key=tuple(row[0]);state=row[1]
        if key in seen or key[1] not in allowed or not isinstance(state,dict):
            raise ValueError('recovery_bundle_state_identity')
        if epoch is not None and (state.get('source_id'),state.get('source_session_id'),state.get('source_generation'))!=tuple(epoch):
            raise ValueError('recovery_bundle_source_epoch')
        seen.add(key);store.save(key,state)
    # Validate complete legacy checkpoint semantics before mutating owner epoch.
    worker=PartitionWorker(routes,partition=partition,replica=replica,checkpoint_store=store,
        recovered_cursor=body['cursor'],mode=mode)
    lease=OwnerLease(authority_root,partition=partition,owner=replica,route=routes.sha256,
        expected_previous_epoch=expected_previous_epoch,recovered_cursor=body['cursor'],required_cursor=required_cursor,
        expected_checkpoint_sha256=expected_sha256)
    worker.lease=lease
    worker._source_epoch=tuple(epoch) if epoch is not None else None
    return worker
