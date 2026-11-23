"""Durable group publication and per-task ACK protocol for the stream worker."""
from pathlib import Path

from ..collection import backfill_flow_state as flow
from ..collection.backfill_group_state import validate_group_ack
from ..contracts.common import read_json, sha256_file
from ..importer.backfill_current_state_adapter import BackfillScope
from ..importer.clickhouse_daily_adapter import SingleWriterGuard
from ..importer.linux_backfill_import_cli import run_one
from .delivery_v2 import validate_delivery_v3
from . import stream_timing as timing


def immutable(path, value):
    if path.exists():
        if read_json(path) != value:
            raise ValueError('immutable group evidence changed: ' + path.name)
    else:
        flow.save(path, value)


def member_payload(request, member, receipt_sha):
    return dict(member, contract=flow.CONTRACT, task_id=request['task_id'],
                plan_sha256=request['descriptor']['plan_sha256'],
                status='BACKFILL_GROUP_VERIFIED', receipt_sha256=receipt_sha,
                group_descriptor=request['descriptor'],
                group_descriptor_sha256=flow.canonical(request['descriptor']),
                group_run_id=request['run_id'], group_manifest_sha256=request['manifest_sha256'])


def validate_request(request, plan):
    if request.get('contract') != 'backfill_group_request_v1' or request.get('task_id') != plan['task_id']:
        raise ValueError('group request identity mismatch')
    if request['descriptor']['plan_sha256'] != flow.canonical(plan):
        raise ValueError('group request plan mismatch')
    for member in request['descriptor']['members']:
        validate_group_ack(member_payload(request, member, '0'*64))
        if not flow.contains_task(plan, {'date': member['date'], 'symbol': member['symbol']}):
            raise ValueError('group member outside plan')
    if not request['descriptor']['members']:
        raise ValueError('empty group request')


def pin_group(root, plan, delivery):
    """Pin membership before any import; caller supplies an already-built group."""
    root, delivery = Path(root), Path(delivery)
    validate_delivery_v3(delivery, expected_task_kind='BACKFILL')
    manifest = read_json(delivery/'manifest.json')
    descriptor = read_json(delivery.parent.parent/'groups'/(manifest['run_id']+'.json'))
    request = {'contract': 'backfill_group_request_v1', 'task_id': plan['task_id'],
               'run_id': manifest['run_id'], 'manifest_sha256': sha256_file(delivery/'manifest.json'),
               'descriptor': descriptor}
    validate_request(request, plan)
    if manifest['source_manifest_sha256'] != flow.canonical(descriptor):
        raise ValueError('group source binding mismatch')
    with SingleWriterGuard(root/'group_protocol.lock'):
        # Check all reservations before writing any; replay repairs partial writes.
        for member in descriptor['members']:
            path = root/'group_members'/(flow.key(member)+'.json')
            if path.exists() and read_json(path) != request:
                raise ValueError('task already assigned to another group')
            if not path.exists() and any((root/d/(flow.key(member)+'.json')).exists()
                                         for d in ('sent', 'confirmed')):
                raise ValueError('task already assigned to single delivery')
        immutable(root/'group_requests'/(request['run_id']+'.json'), request)
        for member in descriptor['members']:
            immutable(root/'group_members'/(flow.key(member)+'.json'), request)
    return request


def publish_group(root, plan, request, delivery, environ, *, importer=run_one, priority_check=None):
    """Audit once, persist proof, then fan out ACKs. Replay never reselects members."""
    root, delivery = Path(root), Path(delivery)
    validate_request(request, plan)
    members = request['descriptor']['members']
    scope = BackfillScope(members[0]['date'], tuple(m['symbol'] for m in members))
    with SingleWriterGuard(root/'group_protocol.lock'):
        immutable(root/'group_requests'/(request['run_id']+'.json'), request)
        for member in members:
            immutable(root/'group_members'/(flow.key(member)+'.json'), request)
        proof_path = root/'group_verified'/(request['run_id']+'.json')
        if proof_path.exists():
            proof = read_json(proof_path)
        else:
            if (sha256_file(delivery/'manifest.json') != request['manifest_sha256'] or
                    read_json(delivery/'manifest.json')['source_manifest_sha256'] != flow.canonical(request['descriptor'])):
                raise ValueError('group delivery changed')
            with timing.stage('group_import_audit', run_id=request['run_id'], members=len(members)):
                result = importer(delivery, scope, environ, execute=True, receipt_root=root/'receipts',
                                  frozen_plan=plan, priority_check=priority_check, cleanup_intermediates=True)
            if result['status'] != 'BACKFILL_VERIFIED':
                return result
            receipt_path = root/'receipts'/(request['run_id']+'.json')
            receipt = read_json(receipt_path)
            if (sha256_file(receipt_path) != result['receipt_sha256'] or
                    receipt['run_id'] != request['run_id'] or receipt['manifest_sha256'] != request['manifest_sha256'] or
                    receipt['scope'] != scope.evidence() or receipt['status'] != 'BACKFILL_VERIFIED' or
                    receipt['audit'].get('status') != 'PASS' or not receipt['audit'].get('ack_eligible')):
                raise ValueError('group receipt validation failed')
            proof = {'request': request, 'receipt': receipt, 'receipt_sha256': result['receipt_sha256']}
            immutable(proof_path, proof)
        if (proof['request'] != request or
                sha256_file(root/'receipts'/(request['run_id']+'.json')) != proof['receipt_sha256'] or
                read_json(root/'receipts'/(request['run_id']+'.json')) != proof['receipt']):
            raise ValueError('group publication proof changed')
        receipt = proof['receipt']
        if (receipt['status'] != 'BACKFILL_VERIFIED' or receipt['run_id'] != request['run_id'] or
                receipt['manifest_sha256'] != request['manifest_sha256'] or receipt['scope'] != scope.evidence() or
                receipt['audit'].get('status') != 'PASS' or not receipt['audit'].get('ack_eligible')):
            raise ValueError('group publication proof is not verified')
        for member in members:
            if priority_check:
                priority_check()
            payload = member_payload(request, member, proof['receipt_sha256'])
            ack = {'payload': payload, 'sha256': flow.canonical(payload)}
            flow.validate_ack(ack, flow.identity(plan, member, member['report_sha256']))
            immutable(root/'acks'/(flow.key(member)+'.json'), ack)
        return {'status': 'GROUP_ACKS_PUBLISHED', 'run_id': request['run_id'], 'members': len(members)}


def confirm_member(root, plan, task, record, ack, *, priority_check=None):
    """Validate local group reservation before reusing exact per-task cleanup."""
    from .stream_backfill_pipeline import cleanup
    root = Path(root)
    if priority_check:
        priority_check()
    request = read_json(root/'group_members'/(flow.key(task)+'.json'))
    validate_request(request, plan)
    payload = flow.validate_ack(ack, flow.identity(plan, task, record['report_sha256']))
    member = next(m for m in request['descriptor']['members'] if flow.key(m) == flow.key(task))
    if payload != member_payload(request, member, payload['receipt_sha256']):
        raise ValueError('group ACK differs from pinned request')
    immutable(root/'confirmed'/(flow.key(task)+'.json'), ack)
    if priority_check:
        priority_check()
    cleanup(root, plan, task, record, ack)
