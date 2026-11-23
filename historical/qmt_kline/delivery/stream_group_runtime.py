"""Opt-in bounded grouping at the ordered stream head; one group in flight."""
from pathlib import Path
import re
import time

from ..collection import backfill_flow_state as flow
from ..collection.holdings_backfill_collector import verify_checkpoint
from ..contracts.common import read_json, sha256_file
from .backfill_delivery_cli import prepare, SourceReviewRequired
from .backfill_group_delivery import prepare_group
from .backfill_group_protocol import pin_group, immutable, validate_request, confirm_member, member_payload
from . import stream_timing as timing


def select_group(root, plan, index, size, priority_check):
    """Use only the available same-day prefix. Never wait to fill a group."""
    if size < 2:
        return None
    selected, ready = [], []
    for task in plan['tasks'][index:index+size]:
        if task['date'] != plan['tasks'][index]['date']:
            break
        name = flow.key(task)+'.json'
        if any((root/d/name).exists() for d in ('sent', 'confirmed', 'reviews', 'group_members')):
            break
        marker = root/'tasks'/name
        if not marker.exists():
            break
        record = read_json(marker)
        if (record.get('date'), record.get('symbol')) != (task['date'], task['symbol']):
            raise ValueError('group task checkpoint identity changed')
        if record.get('status') not in ('COLLECTED', 'QUALITY_REQUIRES_REVIEW'):
            break
        if priority_check:
            priority_check()
        verify_checkpoint(record)
        try:
            delivery = timing.call('single_conversion', prepare, record['report_path'], root/'delivery', frozen_plan=plan, strict_opening=True)
        except SourceReviewRequired:
            break  # Original single-task path persists the review when it reaches this task.
        manifest = read_json(delivery/'manifest.json')
        selected.append({'date': task['date'], 'symbol': task['symbol'],
                         'report_sha256': record['report_sha256'], 'run_id': manifest['run_id'],
                         'manifest_sha256': sha256_file(delivery/'manifest.json')})
        ready.append(delivery)
    if len(selected) < 2:
        return None
    if sum(read_json(p/'manifest.json')['byte_count'] for p in ready) > 64*1024**2 or sum(
            read_json(p/'manifest.json')['row_count'] for p in ready) > 100000:
        return None  # Bounded single-task fallback; no reservation has been published.
    selection = {'plan_sha256': flow.canonical(plan), 'members': selected}
    immutable(root/'group_selections'/(flow.key(selected[0])+'.json'), selection)
    return selection


def cleanup_group(root, plan, request, priority_check=None):
    """Only remove the exact group files after every member ACK and cleanup."""
    from .stream_backfill_pipeline import safe_file
    validate_request(request, plan)
    for member in request['descriptor']['members']:
        name = flow.key(member)+'.json'
        if not (root/'confirmed'/name).exists() or not (root/'cleanup'/name).exists():
            return False
        ack = read_json(root/'confirmed'/name)
        payload = flow.validate_ack(ack, flow.identity(plan, member, member['report_sha256']))
        if payload != member_payload(request, member, payload['receipt_sha256']):
            raise ValueError('group cleanup member identity changed')
        cleaned = read_json(root/'cleanup'/name)
        if cleaned['ack_sha256'] != ack['sha256']:
            raise ValueError('group cleanup ACK changed')
        if cleaned['status'] != 'CLEANED':
            return False
    marker = root/'group_cleanup'/(request['run_id']+'.json')
    owner = root/'delivery'
    directory = owner/'grouped'/'ready'/request['run_id']
    if marker.exists():
        saved = read_json(marker)
        if saved['request_sha256'] != flow.canonical(request):
            raise ValueError('group cleanup request changed')
    else:
        if sha256_file(safe_file(directory/'manifest.json', owner)) != request['manifest_sha256']:
            raise ValueError('group cleanup manifest changed')
        saved = {'request_sha256': flow.canonical(request), 'status': 'CLEANING',
                 'files': [{'path': str(safe_file(p, owner)), 'sha256': sha256_file(p)}
                           for p in directory.iterdir()]}
        flow.save(marker, saved)
    for item in saved['files']:
        path = safe_file(item['path'], owner)
        if path.parent != directory:
            raise ValueError('group cleanup outside exact delivery')
        if path.exists() and sha256_file(path) != item['sha256']:
            raise ValueError('group cleanup payload changed')
    for item in saved['files']:
        if priority_check:
            priority_check()
        safe_file(item['path'], owner).unlink(missing_ok=True)
    saved['status'] = 'CLEANED'
    saved.setdefault('cleaned_epoch', time.time())
    flow.save(marker, saved)
    return True


def windows_group(root, plan, index, size, sftp, remote_root, publisher, priority_check=None):
    from .stream_backfill_pipeline import remote_json, get_remote
    task = plan['tasks'][index]
    mapping = root/'group_members'/(flow.key(task)+'.json')
    selection_path = root/'group_selections'/(flow.key(task)+'.json')
    if mapping.exists():
        request = read_json(mapping)
        validate_request(request, plan)
        immutable(root/'group_requests'/(request['run_id']+'.json'), request)
        for member in request['descriptor']['members']:
            immutable(root/'group_members'/(flow.key(member)+'.json'), request)
        if cleanup_group(root, plan, request, priority_check):
            return None  # Completed members advance via the ordinary verified cursor.
    else:
        selection = read_json(selection_path) if selection_path.exists() else select_group(
            root, plan, index, size, priority_check)
        if selection is None:
            return None
        if selection['plan_sha256'] != flow.canonical(plan) or flow.key(selection['members'][0]) != flow.key(task):
            raise ValueError('group selection identity changed')
        if not 2 <= len(selection['members']) <= 10:
            raise ValueError('invalid group selection size')
        ready = []
        for member in selection['members']:
            if not re.fullmatch(r'backfill_[0-9]{8}_[a-f0-9]{16}', member['run_id']):
                raise ValueError('unsafe selected run id')
            if priority_check:
                priority_check()
            path = root/'delivery'/'ready'/member['run_id']
            if sha256_file(path/'manifest.json') != member['manifest_sha256']:
                raise ValueError('selected delivery changed')
            manifest = read_json(path/'manifest.json')
            if (manifest['source_manifest_sha256'] != member['report_sha256'] or
                    manifest['target_trade_date'] != member['date'] or manifest['run_id'] != member['run_id'] or
                    read_json(path/'universe.json')['symbols'] != [member['symbol']]):
                raise ValueError('selected source changed')
            ready.append(path)
        group = timing.call('group_conversion', prepare_group, ready, root/'delivery'/'grouped', frozen_plan=plan)
        request = pin_group(root, plan, group)
    group = root/'delivery'/'grouped'/'ready'/request['run_id']
    for directory in ('group_members', 'group_requests'):
        publisher._mkdir_if_missing(remote_root+'/'+directory)
    # Recover confirmations before resending: some members may already be cleaned.
    all_confirmed = True
    for member in request['descriptor']['members']:
        if priority_check:
            priority_check()
        name = flow.key(member)+'.json'
        ack = get_remote(sftp, remote_root+'/acks/'+name)
        if ack is None:
            all_confirmed = False
            continue
        record = read_json(root/'tasks'/name)
        timing.call('member_confirm_cleanup', confirm_member, root, plan, member, record, ack, priority_check=priority_check)
    if all_confirmed:
        timing.call('group_cleanup', cleanup_group, root, plan, request, priority_check)
        return {'status': 'GROUP_DELIVERY_CONFIRMED', 'run_id': request['run_id'],
                'members': len(request['descriptor']['members'])}
    remote_request = get_remote(sftp, remote_root+'/group_requests/'+request['run_id']+'.json')
    if remote_request is not None and remote_request != request:
        raise ValueError('remote group request changed')
    if remote_request is None:
        timing.call('group_upload', publisher.publish, group)
        for member in request['descriptor']['members']:
            if priority_check:
                priority_check()
            remote_json(sftp, remote_root+'/group_members/'+flow.key(member)+'.json', request)
        if priority_check:
            priority_check()
        remote_json(sftp, remote_root+'/group_requests/'+request['run_id']+'.json', request)
    return {'status': 'WAITING_FOR_GROUP_ACK', 'run_id': request['run_id'],
            'members': len(request['descriptor']['members'])}
