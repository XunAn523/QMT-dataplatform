"""Linux day import proof, per-member ACK fanout, and Windows cleanup."""
from pathlib import Path
import os
import re

from ..collection import backfill_day_state as day_state
from ..collection import backfill_flow_state as flow
from ..collection.holdings_backfill_collector import verify_checkpoint
from ..contracts.common import ADJUSTMENTS, read_json, sha256_file
from ..importer.backfill_current_state_adapter import BackfillScope
from ..importer.clickhouse_daily_adapter import SingleWriterGuard
from ..importer.linux_backfill_import_cli import run_one
from .delivery_v2 import validate_delivery_v3
from . import stream_timing as timing

DAY_ACK_TRANSPORT = 'DAY_AGGREGATE_V1'
DAY_ACK_BUNDLE_CONTRACT = 'backfill_day_ack_bundle_v1'


def validate_request(request, plan):
    descriptor = request.get('descriptor', {})
    if (request.get('contract') != 'backfill_day_request_v1' or
            request.get('task_id') != plan['task_id'] or
            request.get('plan_sha256') != flow.canonical(plan) or
            request.get('source_sha256') != flow.canonical(descriptor) or
            descriptor.get('contract') != 'backfill_day_delivery_v1' or
            descriptor.get('date') != request.get('date') or
            request.get('run_id') != 'backfill_' + request.get('date', '') + '_' +
            request.get('source_sha256', '')[:16]):
        raise ValueError('day request identity mismatch')
    if request.get('ack_transport') not in (None, DAY_ACK_TRANSPORT):
        raise ValueError('unsupported day ACK transport')
    members = descriptor.get('members', [])
    if not members or [m['symbol'] for m in members] != sorted(set(m['symbol'] for m in members)):
        raise ValueError('invalid day request members')
    for member in members:
        if member['date'] != request['date'] or not flow.contains_task(
                plan, {'date': member['date'], 'symbol': member['symbol']}):
            raise ValueError('day request member outside plan')
    if not re.fullmatch(r'[a-f0-9]{64}', request.get('manifest_sha256', '')):
        raise ValueError('day request manifest missing')
    for member in members:
        if (not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', member.get('symbol', '')) or
                not re.fullmatch(r'[a-f0-9]{64}', member.get('report_sha256', '')) or
                not isinstance(member.get('collection_completed_at'), str)):
            raise ValueError('invalid day member evidence')
        warnings = member.get('quality_warnings', [])
        if not isinstance(warnings, list) or len(warnings) > 1:
            raise ValueError('invalid day member quality warnings')
        for warning in warnings:
            issues = warning.get('issues') if isinstance(warning, dict) else None
            if (warning.get('kind') != 'CROSS_PERIOD_COUNTER_MISMATCH' or
                    not isinstance(issues, list) or not issues or
                    any(not isinstance(issue, str) or
                        not issue.endswith(':daily_mismatch') for issue in issues) or
                    not isinstance(warning.get('comparisons'), list)):
                raise ValueError('invalid day member quality warning')
        route_names = {period + '_' + adjustment
                       for period in flow.plan_periods(plan)
                       for adjustment in ADJUSTMENTS}
        empty = member.get('empty_routes', [])
        missing = member.get('missing_routes', [])
        if (not isinstance(empty, list) or empty != sorted(set(empty)) or
                not isinstance(missing, list) or missing != sorted(set(missing)) or
                set(empty) & set(missing) or
                any(route not in route_names for route in empty + missing)):
            raise ValueError('invalid day member source coverage')
    return request


def member_payload(request, member, receipt_sha):
    return {'contract': flow.CONTRACT, 'task_id': request['task_id'],
            'plan_sha256': request['plan_sha256'], 'date': member['date'],
            'symbol': member['symbol'], 'report_sha256': member['report_sha256'],
            'status': 'BACKFILL_DAY_VERIFIED', 'run_id': request['run_id'],
            'manifest_sha256': request['manifest_sha256'],
            'receipt_sha256': receipt_sha, 'day_descriptor': request['descriptor'],
            'day_descriptor_sha256': request['source_sha256'],
            'day_run_id': request['run_id'],
            'day_manifest_sha256': request['manifest_sha256']}


def validate_member_ack(plan, request, member, ack):
    """Accept an older empty proof only for the exact same all-empty source."""
    payload = flow.validate_ack(ack, flow.identity(plan, member, member['report_sha256']))
    if payload['status'] == 'BACKFILL_EMPTY_VERIFIED':
        routes = sorted(period + '_' + adjustment
                        for period in flow.plan_periods(plan)
                        for adjustment in ADJUSTMENTS)
        if member.get('empty_routes') != routes or member.get('missing_routes', []):
            raise ValueError('legacy empty ACK differs from day source coverage')
        # validate_ack checks the embedded empty report, its hash, and no DB writes.
        return payload
    if payload != member_payload(request, member, payload['receipt_sha256']):
        raise ValueError('day ACK differs from request')
    return payload


def validate_day_ack_bundle(plan, request, bundle):
    """Expand one compact day ACK into the exact per-member ACKs it proves."""
    validate_request(request, plan)
    members = request['descriptor']['members']
    expected = {
        'contract': DAY_ACK_BUNDLE_CONTRACT,
        'status': 'DAY_ACKS_PUBLISHED',
        'task_id': plan['task_id'],
        'plan_sha256': flow.canonical(plan),
        'date': request['date'],
        'run_id': request['run_id'],
        'request_sha256': flow.canonical(request),
        'members': len(members),
    }
    if any(bundle.get(name) != value for name, value in expected.items()):
        raise ValueError('day ACK bundle identity mismatch')
    receipt_sha = bundle.get('receipt_sha256')
    entries = bundle.get('entries')
    if (not re.fullmatch(r'[a-f0-9]{64}', receipt_sha or '') or
            not isinstance(entries, list) or len(entries) != len(members)):
        raise ValueError('day ACK bundle incomplete')
    acks = []
    for member, entry in zip(members, entries):
        if not isinstance(entry, dict) or entry.get('task') != flow.key(member):
            raise ValueError('day ACK bundle member order changed')
        if 'ack' in entry:
            if set(entry) != {'task', 'sha256', 'ack'}:
                raise ValueError('invalid exceptional day ACK entry')
            ack = entry['ack']
            if ack.get('payload', {}).get('status') != 'BACKFILL_EMPTY_VERIFIED':
                raise ValueError('unexpected full ACK in day bundle')
        else:
            if set(entry) != {'task', 'sha256'}:
                raise ValueError('invalid compact day ACK entry')
            payload = member_payload(request, member, receipt_sha)
            ack = {'payload': payload, 'sha256': flow.canonical(payload)}
        if entry.get('sha256') != ack.get('sha256'):
            raise ValueError('day ACK bundle member hash changed')
        if 'ack' in entry:
            validate_member_ack(plan, request, member, ack)
        acks.append(ack)
    hashes = [ack['sha256'] for ack in acks]
    if bundle.get('ack_set_sha256') != flow.canonical(sorted(hashes)):
        raise ValueError('day ACK bundle set changed')
    return acks


def publish_day_ack_bundle(root, plan, request, receipt_sha, acks):
    """Publish one small immutable ACK file while retaining individual evidence."""
    members = request['descriptor']['members']
    if len(acks) != len(members):
        raise ValueError('day ACK bundle member count differs')
    entries = []
    for member, ack in zip(members, acks):
        validate_member_ack(plan, request, member, ack)
        entry = {'task': flow.key(member), 'sha256': ack['sha256']}
        if ack['payload']['status'] == 'BACKFILL_EMPTY_VERIFIED':
            entry['ack'] = ack
        entries.append(entry)
    hashes = [ack['sha256'] for ack in acks]
    bundle = {
        'contract': DAY_ACK_BUNDLE_CONTRACT,
        'status': 'DAY_ACKS_PUBLISHED',
        'task_id': plan['task_id'],
        'plan_sha256': flow.canonical(plan),
        'date': request['date'],
        'run_id': request['run_id'],
        'request_sha256': flow.canonical(request),
        'receipt_sha256': receipt_sha,
        'members': len(members),
        'entries': entries,
        'ack_set_sha256': flow.canonical(sorted(hashes)),
    }
    validate_day_ack_bundle(plan, request, bundle)
    day_state._immutable(
        Path(root) / 'day_acks' / (request['run_id'] + '.json'), bundle)
    return bundle


def day_request_completed(root, plan, request):
    """Validate one compact proof that every member ACK was published."""
    path = Path(root) / 'day_completed' / (request['run_id'] + '.json')
    if not path.exists():
        return False
    marker = read_json(path)
    expected = {
        'contract': 'backfill_day_completed_v1',
        'status': 'DAY_ACKS_PUBLISHED',
        'task_id': plan['task_id'],
        'plan_sha256': flow.canonical(plan),
        'date': request['date'],
        'run_id': request['run_id'],
        'request_sha256': flow.canonical(request),
        'members': len(request['descriptor']['members']),
    }
    if any(marker.get(name) != value for name, value in expected.items()):
        raise ValueError('day completion identity mismatch')
    if not re.fullmatch(r'[a-f0-9]{64}', marker.get('ack_set_sha256', '')):
        raise ValueError('day completion ACK set missing')
    if (request.get('ack_transport') == DAY_ACK_TRANSPORT and not
            (Path(root) / 'day_acks' / (request['run_id'] + '.json')).exists()):
        return False
    return True


def complete_day_request(root, plan, request, ack_hashes):
    """Persist the immutable aggregate after every member ACK was validated."""
    members = request['descriptor']['members']
    if len(ack_hashes) != len(members) or any(
            not re.fullmatch(r'[a-f0-9]{64}', value) for value in ack_hashes):
        raise ValueError('day completion ACK set incomplete')
    marker = {
        'contract': 'backfill_day_completed_v1',
        'status': 'DAY_ACKS_PUBLISHED',
        'task_id': plan['task_id'],
        'plan_sha256': flow.canonical(plan),
        'date': request['date'],
        'run_id': request['run_id'],
        'request_sha256': flow.canonical(request),
        'members': len(members),
        'ack_set_sha256': flow.canonical(sorted(ack_hashes)),
    }
    day_state._immutable(
        Path(root) / 'day_completed' / (request['run_id'] + '.json'), marker)
    return marker


def publish_day(root, plan, request, delivery, environ, *, importer=run_one,
                priority_check=None):
    root, delivery = Path(root), Path(delivery)
    validate_request(request, plan)
    members = request['descriptor']['members']
    scope = BackfillScope(request['date'], tuple(m['symbol'] for m in members),
                          flow.plan_periods(plan))
    with SingleWriterGuard(root / 'day_protocol.lock'):
        committed = root / 'day_requests' / (request['date'] + '.json')
        if committed.exists() and read_json(committed) != request:
            committed = root / 'day_requests' / (request['run_id'] + '.json')
        day_state._immutable(committed, request)
        proof_path = root / 'day_verified' / (request['run_id'] + '.json')
        if proof_path.exists():
            proof = read_json(proof_path)
        else:
            if (sha256_file(delivery / 'manifest.json') != request['manifest_sha256'] or
                    read_json(delivery / 'manifest.json')['source_manifest_sha256'] != request['source_sha256']):
                raise ValueError('day delivery changed')
            validate_delivery_v3(delivery, expected_task_kind='BACKFILL')
            with timing.stage('day_import_audit', run_id=request['run_id'],
                              members=len(members)):
                result = importer(delivery, scope, environ, execute=True,
                                  receipt_root=root / 'receipts', frozen_plan=plan,
                                  priority_check=priority_check, cleanup_intermediates=True)
            if result['status'] != 'BACKFILL_VERIFIED':
                return result
            receipt_path = Path(result['receipt_path'])
            receipt = read_json(receipt_path)
            if (sha256_file(receipt_path) != result['receipt_sha256'] or
                    receipt['run_id'] != request['run_id'] or
                    receipt['manifest_sha256'] != request['manifest_sha256'] or
                    receipt['scope'] != scope.evidence() or receipt['audit'].get('status') != 'PASS' or
                    not receipt['audit'].get('ack_eligible')):
                raise ValueError('day receipt validation failed')
            proof = {'request': request, 'receipt': receipt,
                     'receipt_sha256': result['receipt_sha256']}
            day_state._immutable(proof_path, proof)
        receipt_path = root / 'receipts' / (request['run_id'] + '.json')
        if (proof.get('request') != request or not receipt_path.exists() or
                sha256_file(receipt_path) != proof.get('receipt_sha256') or
                read_json(receipt_path) != proof.get('receipt')):
            raise ValueError('day import proof changed')
        receipt = proof['receipt']
        if (receipt.get('status') != 'BACKFILL_VERIFIED' or
                receipt.get('run_id') != request['run_id'] or
                receipt.get('manifest_sha256') != request['manifest_sha256'] or
                receipt.get('scope') != scope.evidence() or
                receipt.get('audit', {}).get('status') != 'PASS' or
                not receipt.get('audit', {}).get('ack_eligible')):
            raise ValueError('day import proof is not verified')
        acks = []
        for member in members:
            if priority_check:
                priority_check()
            ack_path = root / 'acks' / (flow.key(member) + '.json')
            if ack_path.exists():
                existing = read_json(ack_path)
                if existing.get('payload', {}).get('status') == 'BACKFILL_EMPTY_VERIFIED':
                    validate_member_ack(plan, request, member, existing)
                    acks.append(existing)
                    continue
            payload = member_payload(request, member, proof['receipt_sha256'])
            ack = {'payload': payload, 'sha256': flow.canonical(payload)}
            flow.validate_ack(ack, flow.identity(plan, member, member['report_sha256']))
            day_state._immutable(root / 'acks' / (flow.key(member) + '.json'), ack)
            acks.append(ack)
        publish_day_ack_bundle(root, plan, request, proof['receipt_sha256'], acks)
        complete_day_request(root, plan, request, [ack['sha256'] for ack in acks])
        return {'status': 'DAY_ACKS_PUBLISHED', 'date': request['date'],
                'members': len(members), 'run_id': request['run_id']}


def confirm_member(root, plan, request, task, ack, source_cache=None,
                   ack_reference=None, validated_ack=False):
    """Confirm one fanout ACK, then remove only that member's source CSVs."""
    from .stream_backfill_pipeline import safe_file
    root = Path(root).absolute()
    cache_key = ('validated_day_request_members', id(request), id(plan))
    members = source_cache.get(cache_key) if source_cache is not None else None
    if members is None:
        validate_request(request, plan)
        members = {flow.key(member): member
                   for member in request['descriptor']['members']}
        if source_cache is not None:
            source_cache[cache_key] = members
    member = members.get(flow.key(task))
    if member is None:
        raise ValueError('task is not a day request member')
    name = flow.key(task) + '.json'
    record = read_json(root / 'tasks' / name)
    if ack.get('contract') == flow.DAY_ACK_REFERENCE_CONTRACT:
        flow.validate_day_ack_reference(root, plan, task, record, ack,
                                        cache=source_cache)
        payload = {'status': 'BACKFILL_DAY_VERIFIED'}
        ack_sha256 = ack['ack_sha256']
        stored_confirmation = ack
    elif ack.get('contract') == flow.COMPACT_CONFIRMATION_CONTRACT:
        flow.validate_compact_confirmation(
            root, plan, task, record, ack, allow_missing_day=True)
        return {'status': 'DAY_MEMBER_CONFIRMED', 'task': flow.key(task)}
    else:
        if validated_ack:
            if ack_reference is None:
                raise ValueError('validated day ACK requires a reference')
            payload = ack['payload']
        else:
            payload = validate_member_ack(plan, request, member, ack)
        ack_sha256 = ack['sha256']
        stored_confirmation = ack_reference or ack
        if ack_reference is not None:
            flow.validate_day_ack_reference(
                root, plan, task, record, ack_reference, cache=source_cache)
            if ack_reference.get('ack_sha256') != ack_sha256:
                raise ValueError('day ACK reference differs from member ACK')
    confirmed_path = root / 'confirmed' / name
    if confirmed_path.exists():
        existing_confirmation = read_json(confirmed_path)
        if existing_confirmation.get('contract') == flow.DAY_ACK_REFERENCE_CONTRACT:
            flow.validate_day_ack_reference(
                root, plan, task, record, existing_confirmation,
                cache=source_cache)
            if existing_confirmation.get('ack_sha256') != ack_sha256:
                raise ValueError('replayed ACK differs from day reference')
            stored_confirmation = existing_confirmation
        if existing_confirmation.get('contract') == flow.COMPACT_CONFIRMATION_CONTRACT:
            flow.validate_compact_confirmation(
                root, plan, task, record, existing_confirmation,
                allow_missing_day=True)
            if existing_confirmation.get('ack_sha256') != ack_sha256:
                raise ValueError('replayed ACK differs from compact confirmation')
            return {'status': 'DAY_MEMBER_CONFIRMED', 'task': flow.key(task)}
        if existing_confirmation.get('contract') not in (
                flow.DAY_ACK_REFERENCE_CONTRACT,
                flow.COMPACT_CONFIRMATION_CONTRACT):
            flow.validate_ack(
                existing_confirmation,
                flow.identity(plan, task, record['report_sha256']))
            if existing_confirmation.get('sha256') != ack_sha256:
                raise ValueError('replayed ACK differs from member confirmation')
            stored_confirmation = existing_confirmation
    if payload['status'] == 'BACKFILL_EMPTY_VERIFIED':
        from .stream_backfill_pipeline import cleanup
        # Validate the on-disk source before persisting confirmation or cleanup.
        from ..collection import backfill_suspension as suspension
        verify_checkpoint(record, source_cache)
        flow.validate_ack(ack, suspension.request(plan, task, record))
        day_state._immutable(confirmed_path, ack)
        cleanup(root, plan, task, record, ack)
        return {'status': 'DAY_MEMBER_CONFIRMED', 'task': flow.key(task)}
    day_state._immutable(confirmed_path, stored_confirmation)
    marker = root / 'cleanup' / name
    existing = read_json(marker) if marker.exists() else None
    if existing and existing.get('disposition') == 'DAY_SHARED_SOURCE':
        if existing.get('ack_sha256') != ack_sha256 or not day_state.member_source_released(existing):
            raise ValueError('shared member retention identity changed')
        return {'status': 'DAY_MEMBER_CONFIRMED', 'task': flow.key(task)}
    report_path = safe_file(record['report_path'], root / 'source') if not existing else None
    report = read_json(report_path) if report_path else {}
    if report.get('source_format'):
        from ..collection import backfill_shared_source as shared
        verify_checkpoint(record, source_cache)
        retained = {'ack_sha256': ack_sha256, 'status': 'RETAINED',
                    'disposition': 'DAY_SHARED_SOURCE',
                    'batch_sha256': report['batch_sha256']}
        if report['source_format'] not in shared.FORMATS:
            raise ValueError('unsupported shared source format')
        day_state._immutable(marker, retained)
        return {'status': 'DAY_MEMBER_CONFIRMED', 'task': flow.key(task)}
    if marker.exists():
        saved = read_json(marker)
        if saved.get('ack_sha256') != ack_sha256 or saved.get(
                'disposition') != 'DAY_MEMBER_SOURCE':
            raise ValueError('day member cleanup identity changed')
    else:
        verify_checkpoint(record)
        report_path = safe_file(record['report_path'], root / 'source')
        report = read_json(report_path)
        files = [{'path': str(safe_file(report_path.parent / row['file'], root / 'source')),
                  'sha256': row['sha256']} for row in report['routes'] if row.get('file')]
        saved = {'ack_sha256': ack_sha256, 'status': 'CLEANING',
                 'disposition': 'DAY_MEMBER_SOURCE', 'files': files}
        flow.save(marker, saved)
    for item in saved['files']:
        path = safe_file(item['path'], root / 'source')
        if path.exists() and sha256_file(path) != item['sha256']:
            raise ValueError('day member source changed')
    for item in saved['files']:
        safe_file(item['path'], root / 'source').unlink(missing_ok=True)
    saved['status'] = 'CLEANED'
    flow.save(marker, saved)
    return {'status': 'DAY_MEMBER_CONFIRMED', 'task': flow.key(task)}


def _owned_source_directory(root, name):
    source_root = (root / 'source').absolute()
    if (not isinstance(name, str) or not re.fullmatch(r'[A-Za-z0-9_.-]+', name) or
            name in ('.', '..')):
        raise ValueError('unsafe source cleanup directory')
    path = (source_root / name).absolute()
    if path.parent != source_root:
        raise ValueError('source cleanup outside owned spool')
    if path.exists() and (path.is_symlink() or not path.is_dir() or path.resolve() != path):
        raise ValueError('unsafe source cleanup directory')
    return path


def _remove_source_directory(path):
    if not path.exists():
        return
    directories, files, stack = [], [], [path]
    while stack:
        directory = stack.pop()
        directories.append(directory)
        with os.scandir(str(directory)) as entries:
            for entry in entries:
                attributes = getattr(entry.stat(follow_symlinks=False), 'st_file_attributes', 0)
                if entry.is_symlink() or attributes & 0x400:
                    raise ValueError('source cleanup link/reparse point')
                child = Path(entry.path)
                if entry.is_dir(follow_symlinks=False):
                    stack.append(child)
                elif entry.is_file(follow_symlinks=False):
                    files.append(child)
                else:
                    raise ValueError('source cleanup target is not regular')
    for path in files:
        path.unlink(missing_ok=True)
    for directory in reversed(directories):
        try:
            directory.rmdir()
        except FileNotFoundError:
            pass


def cleanup_day_sources(root, plan, date):
    """Compact a verified day, then remove its no-longer-needed probe directory."""
    root = Path(root).absolute()
    confirmation_path = root / 'day_confirmed' / (date + '.json')
    if not confirmation_path.exists():
        raise ValueError('source cleanup requires day confirmation')
    confirmation = read_json(confirmation_path)
    expected = {'contract': 'backfill_day_source_cleanup_v1',
                'task_id': plan['task_id'], 'plan_sha256': flow.canonical(plan),
                'date': date,
                'day_confirmation_sha256': flow.canonical(confirmation)}
    marker = root / 'day_source_cleanup' / (date + '.json')
    if marker.exists():
        saved = read_json(marker)
        if any(saved.get(name) != value for name, value in expected.items()):
            raise ValueError('day source cleanup evidence changed')
        if (not isinstance(saved.get('sources'), list) or
                saved['sources'] != sorted(set(saved['sources']))):
            raise ValueError('day source cleanup inventory changed')
        if saved.get('status') == 'CLEANED':
            compact_day_confirmations(root, plan, confirmation)
            return True
        if saved.get('status') != 'CLEANING':
            raise ValueError('invalid day source cleanup status')
    else:
        sources, blocked = [], set()
        reference_cache = {}
        for task in day_state._tasks(str(root), plan, date):
            name = flow.key(task) + '.json'
            record = read_json(root / 'tasks' / name)
            ack = read_json(root / 'confirmed' / name)
            if ack.get('contract') == flow.DAY_ACK_REFERENCE_CONTRACT:
                flow.validate_day_ack_reference(
                    root, plan, task, record, ack, cache=reference_cache)
                payload = {'status': 'BACKFILL_DAY_VERIFIED'}
                ack_sha256 = ack['ack_sha256']
            elif ack.get('contract') == flow.COMPACT_CONFIRMATION_CONTRACT:
                flow.validate_compact_confirmation(
                    root, plan, task, record, ack, allow_missing_day=True)
                payload = {'status': 'BACKFILL_DAY_VERIFIED'}
                ack_sha256 = ack['ack_sha256']
            else:
                payload = flow.validate_ack(
                    ack, flow.identity(plan, task, record['report_sha256']))
                ack_sha256 = ack['sha256']
            if not record.get('report_path'):
                continue  # A legacy compact checkpoint has no owned source path.
            report_path = Path(record['report_path']).absolute()
            source_root = (root / 'source').absolute()
            try:
                relative = report_path.relative_to(source_root)
            except ValueError:
                raise ValueError('source report outside owned directory')
            if report_path.name != 'report.json' or len(relative.parts) < 2:
                raise ValueError('source report outside owned directory')
            directory = _owned_source_directory(root, relative.parts[0])
            if not report_path.exists() or flow.digest(str(report_path)) != record['report_sha256']:
                raise ValueError('source report changed before cleanup')
            clean_path = root / 'cleanup' / name
            if clean_path.exists():
                cleaned = read_json(clean_path)
                if (not day_state.member_source_released(cleaned) or
                        cleaned.get('ack_sha256') != ack_sha256):
                    raise ValueError('source cleanup before member cleanup')
                sources.append(directory.name)
            elif payload.get('status') == 'BACKFILL_EMPTY_VERIFIED':
                sources.append(directory.name)
            else:
                blocked.add(directory.name)
        # A QMT split may leave committed routes in its abandoned parent batch.
        # Derive ownership from frozen selections, never from a spool-wide scan.
        started_path = root / 'day_started' / (date + '.json')
        source_format = (read_json(started_path).get('source_format')
                         if started_path.exists() else None)
        if source_format:
            from ..collection import backfill_shared_source as shared
            from ..collection.backfill_day_batch import _batch_root
            if source_format not in shared.FORMATS:
                raise ValueError('unsupported shared source format')
            for selection_path in (root / 'day_batches' / date).glob('*.json'):
                selection = read_json(selection_path)
                tasks = selection.get('collect', [])
                if (selection.get('plan_sha256') != flow.canonical(plan) or
                        any(task.get('date') != date or not flow.contains_task(plan, task)
                            for task in tasks)):
                    raise ValueError('shared cleanup selection changed')
                identity = {'contract': 'backfill_day_batch_v1',
                            'plan_sha256': flow.canonical(plan), 'tasks': tasks,
                            'source_format': source_format}
                directory = _owned_source_directory(root, Path(_batch_root(root / 'source', identity)).name)
                if directory.exists():
                    if read_json(directory / 'batch.json') != identity:
                        raise ValueError('shared cleanup batch changed')
                    sources.append(directory.name)
        saved = dict(expected, sources=sorted(set(sources) - blocked), status='CLEANING')
        flow.save(marker, saved)
    try:
        for name in saved['sources']:
            _remove_source_directory(_owned_source_directory(root, name))
        for member in confirmation['payload']['members']:
            clean_path = root / 'cleanup' / (flow.key(member) + '.json')
            if not clean_path.exists():
                continue
            retained = read_json(clean_path)
            if retained.get('disposition') != 'DAY_SHARED_SOURCE':
                continue
            if retained.get('ack_sha256') != member['ack_sha256']:
                raise ValueError('shared source cleanup ACK changed')
            if retained.get('status') == 'RETAINED':
                retained['status'] = 'CLEANED'
                flow.save(clean_path, retained)
    except OSError as exc:
        if getattr(exc, 'winerror', None) not in (5, 32, 33):
            raise
        from ..collection.backfill_retry import SpoolBusy
        failure = SpoolBusy(exc.errno, 'confirmed spool cleanup busy',
                            getattr(exc, 'filename', None))
        failure.winerror = exc.winerror
        raise failure from exc
    saved['status'] = 'CLEANED'
    flow.save(marker, saved)
    compact_day_confirmations(root, plan, confirmation)
    return True


def compact_day_confirmations(root, plan, confirmation):
    """Replace duplicated aggregate member ACKs after the whole day is durable."""
    root = Path(root).absolute()
    payload = confirmation.get('payload', {})
    if (payload.get('contract') != 'backfill_day_members_v1' or
            payload.get('status') != 'DAY_MEMBERS_VERIFIED' or
            payload.get('task_id') != plan['task_id'] or
            payload.get('plan_sha256') != flow.canonical(plan)):
        raise ValueError('day confirmation cannot compact member ACKs')
    confirmation_sha = flow.canonical(confirmation)
    compacted = 0
    reference_cache = {}
    for member in payload['members']:
        path = root / 'confirmed' / (flow.key(member) + '.json')
        if not path.exists():
            continue
        current = read_json(path)
        expected = flow.compact_confirmation(
            plan, member, member['report_sha256'], member['ack_sha256'],
            confirmation_sha)
        if current.get('contract') == flow.COMPACT_CONFIRMATION_CONTRACT:
            if current != expected:
                raise ValueError('compact member confirmation changed')
            continue
        if current.get('contract') == flow.DAY_ACK_REFERENCE_CONTRACT:
            record = read_json(root / 'tasks' / (flow.key(member) + '.json'))
            flow.validate_day_ack_reference(root, plan, member, record, current,
                                            cache=reference_cache)
            if current.get('ack_sha256') != member['ack_sha256']:
                raise ValueError('day reference ACK identity changed')
            continue
        ack_payload = flow.validate_ack(
            current, flow.identity(plan, member, member['report_sha256']))
        if current.get('sha256') != member['ack_sha256']:
            raise ValueError('day confirmation ACK identity changed')
        # Legacy suspension ACKs are already small and retain special evidence.
        if ack_payload.get('status') != 'BACKFILL_DAY_VERIFIED':
            continue
        flow.save(path, expected)
        compacted += 1
    return compacted


def cleanup_day(root, plan, request):
    """Remove the sealed day delivery only after every new member is cleaned."""
    from .stream_backfill_pipeline import safe_file
    root = Path(root).absolute()
    validate_request(request, plan)
    key = day_state.delivery_key(root, request['date'])
    pinned = root / 'day_requests' / (key + '.json')
    if not pinned.exists() or read_json(pinned) != request:
        raise ValueError('day cleanup differs from pinned request')
    if day_state.confirmed_day(str(root), plan, request['date']):
        cleanup_day_sources(root, plan, request['date'])
        return True
    reference_cache = {}
    for member in request['descriptor']['members']:
        name = flow.key(member) + '.json'
        ack_path, clean_path = root / 'confirmed' / name, root / 'cleanup' / name
        if not ack_path.exists() or not clean_path.exists():
            return False
        ack, cleaned = read_json(ack_path), read_json(clean_path)
        if ack.get('contract') == flow.DAY_ACK_REFERENCE_CONTRACT:
            record = read_json(root / 'tasks' / name)
            flow.validate_day_ack_reference(root, plan, member, record, ack,
                                            cache=reference_cache)
            payload = {'status': 'DAY_MEMBER_CONFIRMED_REFERENCE'}
            ack_sha256 = ack['ack_sha256']
        elif ack.get('contract') == flow.COMPACT_CONFIRMATION_CONTRACT:
            record = read_json(root / 'tasks' / name)
            flow.validate_compact_confirmation(
                root, plan, member, record, ack, allow_missing_day=True)
            payload = {'status': 'DAY_MEMBER_CONFIRMED_COMPACT'}
            ack_sha256 = ack['ack_sha256']
        else:
            payload = validate_member_ack(plan, request, member, ack)
            ack_sha256 = ack['sha256']
        if (not day_state.member_source_released(cleaned) or
                cleaned.get('ack_sha256') != ack_sha256):
            raise ValueError('day cleanup member changed')
        if payload['status'] == 'BACKFILL_EMPTY_VERIFIED' and (
                cleaned.get('disposition') != 'CONFIRMED_SUSPENSION_EMPTY' or
                cleaned.get('files') != []):
            raise ValueError('legacy empty cleanup changed')
    delivery = root / 'delivery' / 'days' / 'ready' / request['run_id']
    marker = root / 'day_cleanup' / (key + '.json')
    if marker.exists():
        saved = read_json(marker)
        if saved.get('request_sha256') != flow.canonical(request):
            raise ValueError('day cleanup request changed')
    else:
        if sha256_file(safe_file(delivery / 'manifest.json', root / 'delivery')) != request['manifest_sha256']:
            raise ValueError('day cleanup manifest changed')
        saved = {'request_sha256': flow.canonical(request), 'status': 'CLEANING',
                 'files': [{'path': str(safe_file(path, root / 'delivery')),
                            'sha256': sha256_file(path)} for path in delivery.iterdir()]}
        flow.save(marker, saved)
    for item in saved['files']:
        path = safe_file(item['path'], root / 'delivery')
        if path.parent != delivery or (path.exists() and sha256_file(path) != item['sha256']):
            raise ValueError('day delivery cleanup changed')
    for item in saved['files']:
        safe_file(item['path'], root / 'delivery').unlink(missing_ok=True)
    saved['status'] = 'CLEANED'
    flow.save(marker, saved)
    result = day_state.confirm_day(str(root), plan, request['date'])
    if result['status'] != 'DAY_MEMBERS_VERIFIED':
        return False
    cleanup_day_sources(root, plan, request['date'])
    return True
