"""Day-mode Windows publication and Linux consumption for stream backfill."""
from pathlib import Path
from types import SimpleNamespace
import re
import time

from ..collection import backfill_day_state as day_state
from ..collection import backfill_flow_state as flow
from ..collection import backfill_retry as retry
from ..collection import backfill_suspension as suspension
from ..collection.holdings_backfill_collector import verify_checkpoint
from ..contracts.common import read_json, sha256_file
from ..importer.backfill_current_state_adapter import DailyWorkPending, BackfillCurrentStateAdapter
from .backfill_day_delivery import prepare_day, SourceReviewRequired
from .backfill_day_protocol import (cleanup_day, cleanup_day_sources,
                                    complete_day_request, confirm_member,
                                    day_request_completed, publish_day,
                                    publish_day_ack_bundle,
                                    validate_day_ack_bundle, validate_request,
                                    validate_member_ack, DAY_ACK_TRANSPORT)
from . import stream_timing as timing

HISTORY_REBUILD_DAYS_PER_CYCLE = 5
COMPLETION_INDEX_CONTRACT = 'backfill_day_completion_index_v1'


def load_completion_state(root, plan, dates):
    """Load derived completion and ACK-compaction restart state."""
    root = Path(root)
    path = root / 'day_completion_index.json'
    if not path.exists():
        return set(), set()
    try:
        value = read_json(path)
        payload = value['payload']
        completed = payload['completed_dates']
        compacted = payload.get('compacted_dates', [])
        known = set(dates)
        if (value.get('sha256') != flow.canonical(payload) or
                payload.get('contract') != COMPLETION_INDEX_CONTRACT or
                payload.get('task_id') != plan['task_id'] or
                payload.get('plan_sha256') != flow.canonical(plan) or
                not isinstance(completed, list) or
                not isinstance(compacted, list) or
                len(completed) != len(set(completed)) or
                len(compacted) != len(set(compacted)) or
                not set(completed) <= known or
                not set(compacted) <= set(completed) or
                any(not (root / 'day_confirmed' / (date + '.json')).exists()
                    for date in completed)):
            raise ValueError('invalid day completion index')
        return set(completed), set(compacted)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        retry.notice('DAY_COMPLETION_INDEX_REBUILD', exc, path=str(path))
        return set(), set()


def load_completion_index(root, plan, dates):
    """Compatibility view for callers that only need completed dates."""
    return load_completion_state(root, plan, dates)[0]


def save_completion_index(root, plan, dates, completed, compacted=None):
    """Atomically checkpoint only dates backed by immutable confirmation files."""
    root = Path(root)
    completed = set(completed)
    compacted = set() if compacted is None else set(compacted)
    ordered = [date for date in dates if date in completed]
    compacted_ordered = [date for date in dates if date in compacted]
    if (len(ordered) != len(completed) or
            len(compacted_ordered) != len(compacted) or
            not compacted <= completed or any(
            not (root / 'day_confirmed' / (date + '.json')).exists()
            for date in ordered)):
        raise ValueError('completion index lacks day confirmation')
    payload = {'contract': COMPLETION_INDEX_CONTRACT,
               'task_id': plan['task_id'],
               'plan_sha256': flow.canonical(plan),
               'completed_dates': ordered,
               'compacted_dates': compacted_ordered}
    flow.save(root / 'day_completion_index.json',
              {'payload': payload, 'sha256': flow.canonical(payload)})


def _publish_reviews(root, plan, date, sftp, remote_root, included=()):
    from .stream_backfill_pipeline import remote_json
    count = 0
    included = set(included)
    for task in day_state._tasks(str(root), plan, date):
        if flow.key(task) in included:
            continue
        record_path = root / 'tasks' / (flow.key(task) + '.json')
        if not record_path.exists():
            continue
        record = read_json(record_path)
        path = root / 'reviews' / (flow.key(task) + '.json')
        if not path.exists():
            continue
        if not flow.review_pending(str(root), plan, task, record):
            raise ValueError('invalid isolated day review')
        remote_json(sftp, remote_root + '/reviews/' + path.name,
                    read_json(path), immutable=False)
        count += 1
    return count


def _review_summary(root, plan, date, included=()):
    included = set(included)
    for task in day_state._tasks(str(root), plan, date):
        if flow.key(task) in included:
            continue
        path = root / 'reviews' / (flow.key(task) + '.json')
        if path.exists():
            value = read_json(path)
            return {'task': flow.key(task), 'reason': value.get('reason')}
    return None


def _resolve_legacy_empty_member(root, plan, task, record, sftp, remote_root):
    """Finish pre-native-coverage empty checkpoints without changing history."""
    from .stream_backfill_pipeline import cleanup, get_remote, remote_json
    if record.get('status') != 'EMPTY_REQUIRES_REVIEW':
        return None
    name = flow.key(task)
    # The old one-stock collector created pending/<task>.json. Native day
    # collection never does, even when QMT returns an empty frame.
    if not (root / 'pending' / (name + '.json')).exists():
        return None
    if suspension.evidence_for(task) is None:
        return {'status': 'DAY_REQUIRES_REVIEW', 'date': task['date'],
                'reason': 'legacy empty member has no reviewed evidence',
                'details': {'symbol': task['symbol']}}
    verify_checkpoint(record)
    request = suspension.request(plan, task, record)
    sent_path = root / 'sent' / (name + '.json')
    if sent_path.exists() and read_json(sent_path) != request:
        raise ValueError('empty sent identity changed')
    flow.save(sent_path, request)
    remote_json(sftp, remote_root + '/requests/' + name + '.json', request)
    ack = get_remote(sftp, remote_root + '/acks/' + name + '.json')
    if ack is None:
        return {'status': 'WAITING_FOR_ACK', 'task': name}
    flow.validate_ack(ack, request)
    if ack['payload']['status'] != 'BACKFILL_EMPTY_VERIFIED':
        raise ValueError('expected empty ACK')
    flow.save(root / 'confirmed' / (name + '.json'), ack)
    cleanup(root, plan, task, record, ack)
    return None


def _windows_day_order(root, dates, completed_cache, compacted_cache=None,
                       role='all'):
    """Publish collected days before ACK polling and verified history."""
    unpublished, pending, history = [], [], []
    compacted_cache = compacted_cache if compacted_cache is not None else set()
    for date in dates:
        if date in completed_cache and date in compacted_cache:
            continue
        collected = (root / 'day_collected' / (date + '.json')).exists()
        confirmed = (root / 'day_confirmed' / (date + '.json')).exists()
        if confirmed:
            history.append(date)
            continue
        if not collected:
            continue
        key = day_state.delivery_key(root, date)
        target = pending if (root / 'day_requests' / (key + '.json')).exists() else unpublished
        target.append(date)
    # Keep the receiver supplied before spending time on local ACK cleanup.
    # Restart evidence remains bounded to five historical days per cycle.
    if role == 'publish':
        # A pinned request without a remote commit may still need reupload.
        return unpublished + pending
    if role == 'confirm':
        return pending + history[:HISTORY_REBUILD_DAYS_PER_CYCLE]
    if role != 'all':
        raise ValueError('invalid day worker role')
    return unpublished + pending + history[:HISTORY_REBUILD_DAYS_PER_CYCLE]


def windows_cycle(root, plan, sftp, remote_root, publisher, priority_check=None,
                  progress=None, completed_cache=None, compacted_cache=None,
                  role='all'):
    from .stream_backfill_pipeline import get_remote, remote_json
    root = Path(root)
    window = day_state.runtime_window(str(root), plan)
    if window.get('plan_sha256') != flow.canonical(plan):
        raise ValueError('rolling day window plan changed')
    capability = get_remote(sftp, remote_root + '/day_runtime.json')
    if capability != {'runtime': flow.DAY_RUNTIME_VERSION,
                      'plan_sha256': flow.canonical(plan)}:
        return {'status': 'PAUSED', 'reason': 'LINUX_DAY_RUNTIME_NOT_READY'}
    if role not in ('all', 'publish', 'confirm'):
        raise ValueError('invalid day worker role')
    if role != 'confirm':
        for directory in ('day_members', 'day_requests', 'day_acks', 'requests',
                          'acks', 'reviews'):
            publisher._mkdir_if_missing(remote_root + '/' + directory)
        remote_json(sftp, remote_root + '/plan.json', plan)
        remote_json(sftp, remote_root + '/day_mode.json', {
            'runtime': flow.DAY_RUNTIME_VERSION, 'plan_sha256': flow.canonical(plan)})
    known_dates = set(window['dates'])
    completed_cache = completed_cache if completed_cache is not None else set()
    compacted_cache = compacted_cache if compacted_cache is not None else set()
    if not completed_cache <= known_dates:
        raise ValueError('completed day cache outside rolling window')
    if not compacted_cache <= completed_cache:
        raise ValueError('compacted day cache outside completed days')
    published, confirmed, deferred = 0, len(completed_cache), 0
    history_rebuilt, history_rebuild_seconds = 0, 0.0
    first_review = None

    def remember_completed(date):
        nonlocal confirmed
        if date not in completed_cache:
            completed_cache.add(date)
            confirmed += 1

    def remember_compacted(date):
        remember_completed(date)
        compacted_cache.add(date)
        try:
            save_completion_index(root, plan, window['dates'], completed_cache,
                                  compacted_cache)
        except OSError as exc:
            retry.notice('DAY_COMPLETION_INDEX_WRITE_WAIT', exc,
                         path=str(root / 'day_completion_index.json'))

    def report(event, date):
        if progress is None:
            return
        value = {'status': 'DAY_PIPELINE_RUNNING', 'event': event, 'date': date,
                 'published_days': published, 'completed_days': confirmed,
                 'deferred_members': deferred, 'window_days': len(window['dates'])}
        try:
            progress(value)
        except OSError as exc:
            retry.notice('DAY_PROGRESS_WRITE_WAIT', exc, date=date, event=event)

    # The publisher owns new work and lost remote commits. The confirmer owns
    # committed requests and bounded restart cleanup of verified history.
    dates = _windows_day_order(root, window['dates'], completed_cache,
                               compacted_cache, role=role)

    for date in dates:
        try:
            if priority_check:
                priority_check()
            historical = (root / 'day_confirmed' / (date + '.json')).exists()
            history_started = time.monotonic() if historical else None
            if role != 'all' and not historical:
                delivery_key = day_state.delivery_key(root, date)
                pinned = root / 'day_requests' / (delivery_key + '.json')
                if pinned.exists():
                    request = read_json(pinned)
                    validate_request(request, plan)
                    remote_key = date if delivery_key == date else request['run_id']
                    remote_request = timing.call(
                        'day_request_lookup', get_remote, sftp,
                        remote_root + '/day_requests/' + remote_key + '.json')
                    if remote_request is not None and remote_request != request:
                        raise ValueError('remote day request changed')
                    if remote_request is not None:
                        if role == 'publish':
                            continue
                    else:
                        # A local pin precedes upload. Only ACK evidence can
                        # transfer ownership to confirmation if its remote
                        # commit was subsequently lost.
                        remote_ack = (request.get('ack_transport') == DAY_ACK_TRANSPORT and
                                      timing.call('day_ack_lookup', get_remote, sftp,
                                                  remote_root + '/day_acks/' + request['run_id'] + '.json')
                                      is not None)
                        local_ack = any((root / 'confirmed' / (
                            flow.key(member) + '.json')).exists()
                            for member in request['descriptor']['members'])
                        if role == 'publish' and (remote_ack or local_ack):
                            continue
                        if role == 'confirm' and not (remote_ack or local_ack):
                            continue
                elif role == 'confirm':
                    continue
            if timing.call('day_confirmed_check', day_state.confirmed_day,
                           str(root), plan, date):
                if role == 'publish':
                    continue
                cleanup_day_sources(root, plan, date)
                remember_compacted(date)
                if historical:
                    history_rebuilt += 1
                    history_rebuild_seconds += time.monotonic() - history_started
                continue
            if not (root / 'day_collected' / (date + '.json')).exists():
                continue
            source_cache = {}
            # Resume confirmed cleanup before validating a partially deleted package.
            delivery_key = day_state.delivery_key(root, date)
            pinned = root / 'day_requests' / (delivery_key + '.json')
            pinned_bundle = None
            if pinned.exists():
                with timing.stage('day_pinned_ack_resume', date=date):
                    request = read_json(pinned)
                    validate_request(request, plan)
                    local_acks = True
                    for member in request['descriptor']['members']:
                        ack_path = root / 'confirmed' / (flow.key(member) + '.json')
                        if not ack_path.exists():
                            local_acks = False
                            continue
                        confirm_member(root, plan, request, member, read_json(ack_path),
                                       source_cache=source_cache)
                if local_acks:
                    if cleanup_day(root, plan, request):
                        remember_compacted(date)
                        report('DAY_CONFIRMED', date)
                    else:
                        legacy_wait = False
                        for task in day_state.remaining_tasks(root, plan, date):
                            path = root / 'tasks' / (flow.key(task) + '.json')
                            if path.exists():
                                result = _resolve_legacy_empty_member(
                                    root, plan, task, read_json(path), sftp, remote_root)
                                legacy_wait = legacy_wait or result is not None
                        if not legacy_wait:
                            if cleanup_day(root, plan, request):
                                remember_compacted(date)
                                report('DAY_CONFIRMED', date)
                            else:
                                day_state.advance_delivery(root, plan, date)
                    continue
                # The committed remote request already points to a complete
                # upload. While Linux has not published its aggregate ACK,
                # avoid rescanning members and revalidating the large package.
                if request.get('ack_transport') == DAY_ACK_TRANSPORT:
                    pinned_bundle = timing.call('day_ack_lookup', get_remote, sftp,
                                                remote_root + '/day_acks/' + request['run_id'] + '.json')
                    if pinned_bundle is None:
                        remote_key = date if delivery_key == date else request['run_id']
                        remote_request = timing.call(
                            'day_request_lookup', get_remote, sftp,
                            remote_root + '/day_requests/' + remote_key + '.json')
                        if remote_request is not None:
                            if remote_request != request:
                                raise ValueError('remote day request changed')
                            published += 1
                            continue
            legacy_pending = None
            remaining = []
            with timing.stage('day_member_scan', date=date):
                for task in day_state._tasks(str(root), plan, date):
                    record_path = root / 'tasks' / (flow.key(task) + '.json')
                    if not record_path.exists():
                        deferred += 1
                        continue
                    record = read_json(record_path)
                    if flow.confirmed(str(root), plan, task, record):
                        continue
                    legacy_result = _resolve_legacy_empty_member(
                        root, plan, task, record, sftp, remote_root)
                    if legacy_result is not None:
                        if legacy_result['status'] == 'DAY_REQUIRES_REVIEW':
                            return legacy_result
                        legacy_pending = legacy_result
                    if not flow.confirmed(str(root), plan, task, record):
                        remaining.append((task, record))
            if not remaining:
                _publish_reviews(root, plan, date, sftp, remote_root)
                result = day_state.confirm_day(str(root), plan, date)
                if result['status'] == 'DAY_MEMBERS_VERIFIED':
                    cleanup_day_sources(root, plan, date)
                    remember_compacted(date)
                    report('DAY_CONFIRMED', date)
                continue
            if legacy_pending is not None and all(
                    record.get('status') == 'EMPTY_REQUIRES_REVIEW'
                    for _, record in remaining):
                return legacy_pending
            local_request = root / 'day_requests' / (delivery_key + '.json')
            local_cleanup = root / 'day_cleanup' / (delivery_key + '.json')
            if local_request.exists() and local_cleanup.exists():
                request = read_json(local_request)
                validate_request(request, plan)
                if cleanup_day(root, plan, request):
                    remember_compacted(date)
                    report('DAY_CONFIRMED', date)
                    continue
                # The data package is clean; a separately reviewed empty member
                # still awaits its no-database ACK.
                continue
            try:
                ready, request = timing.call('day_conversion', prepare_day, root, plan, date,
                                             priority_check=priority_check)
            except SourceReviewRequired as exc:
                isolated = _publish_reviews(root, plan, date, sftp, remote_root)
                if isolated:
                    deferred += isolated
                    if first_review is None:
                        first_review = _review_summary(root, plan, date)
                    continue
                return {'status': 'DAY_REQUIRES_REVIEW', 'date': date,
                        'reason': str(exc), 'details': exc.details}
            included = [flow.key(member) for member in request['descriptor']['members']]
            isolated = _publish_reviews(root, plan, date, sftp, remote_root, included)
            deferred += isolated
            if isolated and first_review is None:
                first_review = _review_summary(root, plan, date, included)
            validate_request(request, plan)
            members = request['descriptor']['members']
            all_acked = True
            if request.get('ack_transport') == DAY_ACK_TRANSPORT:
                bundle = pinned_bundle if pinned_bundle is not None else timing.call(
                    'day_ack_lookup', get_remote, sftp,
                    remote_root + '/day_acks/' + request['run_id'] + '.json')
                if bundle is None:
                    all_acked = False
                else:
                    acks = timing.call('day_ack_validation',
                                       validate_day_ack_bundle, plan, request, bundle)
                    bundle_path = root / 'day_ack_bundles' / (request['run_id'] + '.json')
                    day_state._immutable(bundle_path, bundle)
                    request_sha = flow.canonical(request)
                    bundle_sha = flow.canonical(bundle)
                    for member_index, (member, ack) in enumerate(zip(members, acks)):
                        if priority_check:
                            priority_check()
                        reference = flow.day_ack_reference(
                            plan, member, member['report_sha256'], ack['sha256'],
                            request['run_id'], request_sha, bundle_sha, member_index)
                        timing.call('day_member_cleanup', confirm_member, root, plan,
                                    request, member, ack, source_cache=source_cache,
                                    ack_reference=reference, validated_ack=True)
            else:
                for member in members:
                    if priority_check:
                        priority_check()
                    ack = get_remote(
                        sftp, remote_root + '/acks/' + flow.key(member) + '.json')
                    if ack is None:
                        all_acked = False
                    else:
                        timing.call('day_member_cleanup', confirm_member, root, plan,
                                    request, member, ack, source_cache=source_cache)
            if all_acked:
                if timing.call('day_delivery_cleanup', cleanup_day, root, plan, request):
                    remember_compacted(date)
                continue
            remote_key = date if delivery_key == date else request['run_id']
            remote_request = timing.call('day_request_lookup', get_remote, sftp,
                                         remote_root + '/day_requests/' + remote_key + '.json')
            if remote_request is not None:
                if remote_request != request:
                    raise ValueError('remote day request changed')
                published += 1
                continue
            timing.call('day_upload', publisher.publish, ready)
            if request.get('ack_transport') != DAY_ACK_TRANSPORT:
                for member in request['descriptor']['members']:
                    if priority_check:
                        priority_check()
                    remote_json(sftp, remote_root + '/day_members/' + flow.key(member) + '.json', request)
            if priority_check:
                priority_check()
            timing.call('day_request_publish', remote_json, sftp,
                        remote_root + '/day_requests/' + remote_key + '.json', request)
            published += 1
            report('DAY_PUBLISHED', date)
        except OSError as exc:
            if not retry.retryable(exc):
                raise
            deferred += 1
            retry.notice('DAY_RECOVERY_WAIT', exc, date=date,
                         path=getattr(exc, 'filename', None))
            if first_review is None:
                first_review = {'date': date, 'reason': 'RECOVERY_WAIT',
                                'error_type': type(exc).__name__}
            continue
    if confirmed == len(window['dates']):
        return {'status': 'DAY_WINDOW_COMPLETE', 'completed_days': confirmed,
                'history_rebuilt_days': history_rebuilt,
                'history_rebuild_seconds': round(history_rebuild_seconds, 3)}
    return {'status': 'DAY_PIPELINE_RUNNING', 'published_days': published,
            'completed_days': confirmed, 'deferred_members': deferred,
            'review': first_review,
            'history_rebuilt_days': history_rebuilt,
            'history_rebuild_seconds': round(history_rebuild_seconds, 3),
            'window_days': len(window['dates'])}


def linux_cycle(root, plan, environ, importer, priority_check):
    """Consume only committed day packages; absent future mappings are not reviews."""
    root = Path(root)
    # Old empty requests can coexist with day mode. Consume actual request files,
    # never scan all future stock-day tasks to find them.
    for path in sorted((root / 'requests').glob('*.json'), reverse=True):
        sent = read_json(path)
        if sent.get('kind') != 'SUSPENSION_EMPTY':
            continue
        task = {'date': sent['date'], 'symbol': sent['symbol']}
        if (path.name != flow.key(task) + '.json' or not flow.contains_task(plan, task) or
                any(sent.get(k) != v for k, v in flow.identity(
                    plan, task, sent['report_sha256']).items()) or
                not re.fullmatch(r'backfill_[0-9]{8}_[a-f0-9]{16}', sent['run_id'])):
            raise ValueError('legacy empty request identity mismatch')
        suspension.validate_request(sent)
        ack_path = root / 'acks' / path.name
        if ack_path.exists():
            flow.validate_ack(read_json(ack_path), sent)
            continue
        guard = SimpleNamespace(priority_check=priority_check,
                                daily_queue_path=Path(environ['QMT_DAILY_LINUX_QUEUE_FILE']),
                                daily_incoming_root=Path(environ['QMT_DAILY_LINUX_INCOMING_ROOT']))
        try:
            BackfillCurrentStateAdapter.ensure_daily_idle(guard)
            receipt = dict(sent, status='BACKFILL_EMPTY_VERIFIED', database_written=False)
            receipt_path = root / 'receipts' / (flow.key(task) + '_empty.json')
            day_state._immutable(receipt_path, receipt)
            BackfillCurrentStateAdapter.ensure_daily_idle(guard)
            payload = dict(receipt, receipt_sha256=sha256_file(receipt_path))
            ack = {'payload': payload, 'sha256': flow.canonical(payload)}
            flow.validate_ack(ack, sent)
            day_state._immutable(ack_path, ack)
            return {'status': 'EMPTY_ACK_PUBLISHED', 'task': flow.key(task)}
        except DailyWorkPending as exc:
            return {'status': 'WAITING_FOR_DAILY', 'reason': str(exc)}
    committed = []
    request_root = root / 'day_requests'
    for path in request_root.glob('*.json') if request_root.is_dir() else ():
        request = read_json(path)
        validate_request(request, plan)
        if path.name not in (request['date'] + '.json', request['run_id'] + '.json'):
            raise ValueError('unexpected committed day request name')
        committed.append((request['date'], path.name != request['date'] + '.json',
                          path.name, request))
    committed.sort(key=lambda item: (item[0], not item[1], item[2]), reverse=True)
    for _, _, _, request in committed:
        if day_request_completed(root, plan, request):
            continue
        missing = []
        ack_hashes = []
        for member in request['descriptor']['members']:
            name = flow.key(member) + '.json'
            ack_path = root / 'acks' / name
            if ack_path.exists():
                ack = read_json(ack_path)
                validate_member_ack(plan, request, member, ack)
                ack_hashes.append(ack['sha256'])
                continue
            if request.get('ack_transport') != DAY_ACK_TRANSPORT:
                mapping = root / 'day_members' / name
                if not mapping.exists():
                    return {'status': 'WAITING_FOR_DAY_MAPPING', 'task': name[:-5]}
                if read_json(mapping) != request:
                    raise ValueError('day member mapping changed')
            missing.append(member)
        if not missing:
            if request.get('ack_transport') == DAY_ACK_TRANSPORT:
                proof = read_json(
                    root / 'day_verified' / (request['run_id'] + '.json'))
                acks = [read_json(root / 'acks' / (flow.key(member) + '.json'))
                        for member in request['descriptor']['members']]
                publish_day_ack_bundle(root, plan, request,
                                       proof['receipt_sha256'], acks)
            complete_day_request(root, plan, request, ack_hashes)
            continue
        try:
            return publish_day(root, plan, request,
                               root / 'incoming' / request['run_id'], environ,
                               importer=importer, priority_check=priority_check)
        except DailyWorkPending as exc:
            return {'status': 'WAITING_FOR_DAILY', 'reason': str(exc)}
    return {'status': 'WAITING_FOR_DAY_REQUEST',
            'completed_day_requests': len(committed)}


def linux_task(root, plan, task, environ, importer, priority_check):
    """Return None when this ordered task is not assigned to day mode."""
    root = Path(root)
    name = flow.key(task)
    mapping = root / 'day_members' / (name + '.json')
    if not mapping.exists():
        return None
    request = read_json(mapping)
    validate_request(request, plan)
    if not any(flow.key(member) == name for member in request['descriptor']['members']):
        raise ValueError('day mapping excludes task')
    committed = root / 'day_requests' / (request['date'] + '.json')
    supplement = root / 'day_requests' / (request['run_id'] + '.json')
    if supplement.exists():
        committed = supplement
    if not committed.exists():
        return {'status': 'WAITING_FOR_DAY_REQUEST', 'task': name}
    if read_json(committed) != request:
        if committed != supplement and not supplement.exists():
            # A supplement's member mapping may arrive before its commit file.
            previous = read_json(committed)
            validate_request(previous, plan)
            if not ({flow.key(member) for member in previous['descriptor']['members']} &
                    {flow.key(member) for member in request['descriptor']['members']}):
                return {'status': 'WAITING_FOR_DAY_REQUEST', 'task': name}
        raise ValueError('committed day request changed')
    ack = root / 'acks' / (name + '.json')
    if ack.exists():
        flow.validate_ack(read_json(ack), flow.identity(
            plan, task, next(m['report_sha256'] for m in request['descriptor']['members']
                             if flow.key(m) == name)))
        return {'status': 'DAY_MEMBER_ALREADY_ACKED', 'task': name}
    try:
        return publish_day(root, plan, request, root / 'incoming' / request['run_id'],
                           environ, importer=importer, priority_check=priority_check)
    except DailyWorkPending as exc:
        return {'status': 'WAITING_FOR_DAILY', 'reason': str(exc)}
