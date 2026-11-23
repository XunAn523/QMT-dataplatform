"""One bounded stream cycle on Windows or Linux; CLI can follow with heartbeats."""
import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import posixpath
import re
import time
from zoneinfo import ZoneInfo
from types import SimpleNamespace
from contextlib import nullcontext

from ..collection import backfill_flow_state as flow
from ..collection import backfill_day_state as day_state
from ..collection import backfill_retry as retry
from ..collection import backfill_suspension as suspension
from ..collection.holdings_backfill_collector import verify_checkpoint
from ..contracts.common import read_json, sha256_file
from ..importer.backfill_current_state_adapter import BackfillScope, DailyWorkPending, BackfillCurrentStateAdapter
from ..importer.clickhouse_daily_adapter import SingleWriterGuard
from ..importer.linux_backfill_import_cli import run_one
from .backfill_delivery_cli import prepare, BackfillSftpPublisher, SourceReviewRequired
from .windows_daily_sftp_cli import config_from_environment, connect_sftp
from . import stream_timing as timing


def daily_permission(queue_path, calendar_path, ack_root, now=None):
    """Fail closed. Calendar must explicitly cover today, including nontrading days."""
    from .windows_daily_ack_cli import _validate_local_ack
    now = now or datetime.now(ZoneInfo('Asia/Shanghai'))
    today = now.strftime('%Y%m%d')
    try:
        calendar = read_json(calendar_path)
        if not calendar['coverage_start'] <= today <= calendar['coverage_end']:
            return 'CALENDAR_STALE'
        queue = read_json(queue_path)['runs']
        if not isinstance(queue, dict):
            return 'DAILY_STATE_INVALID'
        if any(record.get('status') != 'DELIVERY_CONFIRMED' for record in queue.values()):
            return 'DAILY_PENDING'
        if today in calendar['trade_dates'] and now.strftime('%H%M') >= '1515':
            records = [r for r in queue.values() if r.get('target_trade_date') == today]
            if not records:
                return 'DAILY_PROTECTED_WINDOW'
            for record in records:
                _validate_local_ack(Path(ack_root) / record['run_id'], record)
        return None
    except (OSError, ValueError, KeyError, TypeError):
        return 'DAILY_STATE_UNAVAILABLE'


def remote_json(sftp, path, value, immutable=True):
    try:
        with sftp.open(path, 'r') as stream:
            old = json.loads(stream.read())
        if immutable:
            if old != value:
                raise ValueError('remote identity changed: ' + path)
            return
    except FileNotFoundError:
        pass
    temporary = path + '.partial'
    with sftp.open(temporary, 'w') as stream:
        stream.write(json.dumps(value, sort_keys=True))
        stream.flush()
    if immutable:
        sftp.rename(temporary, path)
    else:
        sftp.posix_rename(temporary, path)


def get_remote(sftp, path):
    try:
        with sftp.open(path, 'r') as stream:
            return json.loads(stream.read())
    except FileNotFoundError:
        return None


def load_day_window_state(root, plan):
    """Load collector-owned day state without making sender startup order fatal."""
    dates, completed, _ = load_day_window_compaction_state(root, plan)
    return dates, completed


def load_day_window_compaction_state(root, plan):
    """Load day completion plus the derived ACK-compaction cursor."""
    root = Path(root)
    if not (root / 'day_window.json').exists():
        raise DailyWorkPending('DAY_WINDOW_NOT_READY')
    from .stream_day_runtime import load_completion_state
    dates = day_state.runtime_window(str(root), plan)['dates']
    completed, compacted = load_completion_state(root, plan, dates)
    return dates, completed, compacted


def coordination_status(result, side):
    value = {'side': side, 'updated_epoch': time.time(),
             'status': result.get('status')}
    for key in ('reason', 'error_type', 'event', 'date', 'task', 'run_id', 'members',
                'published_days', 'completed_days', 'deferred_members',
                'window_days', 'review'):
        if result.get(key) is not None:
            value[key] = result[key]
    details = result.get('details')
    if isinstance(details, dict):
        value['details'] = {key: details[key] for key in ('symbol', 'issues')
                            if key in details}
    return value


def persist_stopped_status(root, side, exc):
    """Make a fatal worker exit visible without persisting exception text."""
    result = {'status': 'STOPPED_ERROR', 'error_type': type(exc).__name__}
    flow.save(Path(root) / 'worker_status.json', result)
    flow.save(Path(root) / (side + '_status.json'), coordination_status(result, side))
    return result


def safe_file(path, root):
    root = Path(root).absolute()
    path = Path(path).absolute()
    if root.is_symlink() or root.resolve() != root or not path.is_relative_to(root) or path == root:
        raise ValueError('cleanup outside owned spool')
    for parent in (path, *path.parents):
        if parent == root:
            break
        if parent.is_symlink() or (parent.exists() and getattr(parent.lstat(), 'st_file_attributes', 0) & 0x400):
            raise ValueError('cleanup link/reparse point')
    if path.exists() and not path.is_file():
        raise ValueError('cleanup target is not a regular file')
    return path


def cleanup(root, plan, task, record, ack):
    """Persist exact deletion inventory before deleting; restart finishes the same inventory."""
    root = Path(root).absolute()
    payload = flow.validate_ack(ack, flow.identity(plan, task, record['report_sha256']))
    marker = root / 'cleanup' / (flow.key(task) + '.json')
    if payload['status'] == 'BACKFILL_EMPTY_VERIFIED':
        verify_checkpoint(record)
        expected = suspension.request(plan, task, record)
        flow.validate_ack(ack, expected)
        # Empty reports export no files. Preserve all source and review evidence.
        saved = {'ack_sha256': ack['sha256'], 'status': 'CLEANED', 'files': [],
                 'disposition': 'CONFIRMED_SUSPENSION_EMPTY'}
        if marker.exists() and read_json(marker) != saved:
            raise ValueError('empty cleanup record changed')
        flow.save(marker, saved)
        (root / 'pending' / (flow.key(task) + '.json')).unlink(missing_ok=True)
        return
    if marker.exists():
        saved = read_json(marker)
        if saved['ack_sha256'] != ack['sha256']:
            raise ValueError('cleanup ACK changed')
    else:
        verify_checkpoint(record)
        report_path = safe_file(record['report_path'], root / 'source')
        report = read_json(report_path)
        delivery = root / 'delivery' / 'ready' / payload['run_id']
        if sha256_file(delivery / 'manifest.json') != payload['manifest_sha256']:
            raise ValueError('cleanup manifest changed')
        files = [(safe_file(report_path.parent / r['file'], root / 'source'), r['sha256'])
                 for r in report['routes'] if r.get('file')]
        files.extend((safe_file(p, root / 'delivery'), sha256_file(p)) for p in delivery.iterdir())
        saved = {'ack_sha256': ack['sha256'], 'status': 'CLEANING',
                 'files': [{'path': str(p), 'sha256': sha} for p, sha in files]}
        flow.save(marker, saved)
    targets = []
    for item in saved['files']:
        path = Path(item['path'])
        owner = root / ('source' if path.is_relative_to(root / 'source') else 'delivery')
        path = safe_file(path, owner)
        if path.exists() and sha256_file(path) != item['sha256']:
            raise ValueError('cleanup file changed')
        targets.append(path)
    for path in targets:
        path.unlink(missing_ok=True)
    saved['status'] = 'CLEANED'
    saved.setdefault('cleaned_epoch', time.time())
    flow.save(marker, saved)
    (root / 'pending' / (flow.key(task) + '.json')).unlink(missing_ok=True)


class StreamProgress:
    """Exclusive-worker cursor. Rebuild from immutable ACKs once after restart.

    The on-disk cursor is diagnostic only, never trusted to skip verification.
    """
    def __init__(self, root, plan, side):
        self.root, self.plan_sha, self.side = Path(root), flow.canonical(plan), side
        self.index = 0
        self.plan_published = False
        self.remote_plan_signature = None
        self.review_count = 0
        self.deferred = set()

    def review(self, index):
        self.deferred.add(index)
        self.review_count = len(self.deferred)

    def resolved(self, index):
        self.deferred.discard(index)
        self.review_count = len(self.deferred)

    def indices(self, plan):
        if self.side == 'linux':
            for index in sorted(self.deferred):
                name = flow.key(plan['tasks'][index]) + '.json'
                if ((self.root/'requests'/name).exists() or
                        (self.root/'group_members'/name).exists() or
                        (self.root/'day_members'/name).exists()):
                    yield index
        yield from range(self.index, len(plan['tasks']))

    def advance(self, index):
        self.index = max(self.index, index + 1)

    def snapshot(self):
        # One diagnostic write per cycle, not one fsync per historical ACK on restart.
        flow.save(self.root / (self.side + '_cursor.json'),
                  {'plan_sha256': self.plan_sha, 'next_index': self.index,
                   'review_count': self.review_count, 'runtime': flow.RUNTIME_VERSION})


def quarantine(root, plan, task, record, reason, details=None):
    value = dict(flow.identity(plan, task, record['report_sha256']),
                 status='REVIEW_REQUIRED', reason=reason, details=details or {})
    path = root / 'reviews' / (flow.key(task) + '.json')
    if path.exists() and read_json(path) != value:
        # Preserve prior review decisions when a newer policy changes the finding.
        previous = read_json(path)
        flow.save(root / 'review_history' / (flow.canonical(previous) + '.json'), previous)
    flow.save(path, value)
    return value


def publish_review(sftp, remote_root, value):
    # A review is not an ACK. Linux records the unresolved task but may process later work.
    remote_json(sftp, remote_root + '/reviews/' + flow.key(value) + '.json', value, immutable=False)


def windows_cycle(root, sftp, remote_root, reason, progress=None, managed_permit=False, retry_reviews=False, priority_check=None, group_size=1):
    root = Path(root).absolute()
    plan = flow.load_plan(root / 'plan.json')
    if type(group_size) is not int or group_size not in (1, 2, 5, 10):
        raise ValueError('group size must be 1, 2, 5 or 10')
    progress = progress or StreamProgress(root, plan, 'windows')
    if progress.plan_sha != flow.canonical(plan):
        raise ValueError('worker plan changed')
    permit = {'contract': flow.CONTRACT, 'task_id': plan['task_id'],
              'plan_sha256': flow.canonical(plan), 'updated_epoch': time.time(),
              'allowed': reason is None and not (root / 'STOP').exists(),
              'reason': reason or ('MANUAL_STOP' if (root / 'STOP').exists() else None)}
    if not managed_permit:
        flow.save(root / 'permit.json', permit)
    class PriorityPublisher(BackfillSftpPublisher):
        def _put_atomic(self, *args, **kwargs):
            if priority_check:
                priority_check()
            return super()._put_atomic(*args, **kwargs)
    publisher = PriorityPublisher(sftp, posixpath.join(remote_root, 'incoming'))
    for directory in (remote_root, remote_root + '/incoming', remote_root + '/requests', remote_root + '/acks', remote_root + '/reviews'):
        publisher._mkdir_if_missing(directory)
    if not managed_permit:
        remote_json(sftp, remote_root + '/permit.json', permit, immutable=False)
    else:
        permit = flow.read(root / 'permit.json')
        if flow.permit_reason(permit, plan):
            return {'status': 'PAUSED', 'reason': flow.permit_reason(permit, plan)}
    if not permit['allowed']:
        return {'status': 'PAUSED', 'reason': permit['reason']}
    if not progress.plan_published:
        remote_json(sftp, remote_root + '/plan.json', plan)
        progress.plan_published = True
    for index in progress.indices(plan):
        if priority_check:
            priority_check()
        task = plan['tasks'][index]
        name = flow.key(task)
        marker = root / 'tasks' / (name + '.json')
        if not marker.exists():
            return {'status': 'WAITING_FOR_COLLECTOR', 'task': name}
        record = read_json(marker)
        expected = flow.identity(plan, task, record['report_sha256'])
        confirmation = root / 'confirmed' / (name + '.json')
        grouped = (root/'group_members'/(name+'.json')).exists()
        selected = (root/'group_selections'/(name+'.json')).exists()
        if grouped or selected or (group_size > 1 and not confirmation.exists()):
            from .stream_group_runtime import windows_group
            if group_size > 1 and not grouped and not selected:
                try:
                    collector_state = flow.read(root/'collector_status.json')
                except (OSError, ValueError):
                    collector_state = {}
                if collector_state.get('runtime') != flow.RUNTIME_VERSION:
                    return {'status': 'PAUSED', 'reason': 'GROUP_COLLECTOR_NOT_READY'}
            group_result = windows_group(root, plan, index, group_size, sftp, remote_root, publisher, priority_check)
            if group_result is not None:
                return group_result
        if confirmation.exists():
            ack = read_json(confirmation)
            flow.validate_ack(ack, expected)
            cleaned = root / 'cleanup' / (name + '.json')
            if not cleaned.exists() or read_json(cleaned)['status'] != 'CLEANED':
                cleanup(root, plan, task, record, ack)
                return {'status': 'CLEANED', 'task': name}
            if read_json(cleaned)['ack_sha256'] != ack['sha256']:
                raise ValueError('cleanup ACK changed')
            (root / 'pending' / (name + '.json')).unlink(missing_ok=True)
            progress.resolved(index)
            progress.advance(index)
            continue
        if flow.review_pending(str(root), plan, task, record) and not retry_reviews:
            publish_review(sftp, remote_root, read_json(root / 'reviews' / (name + '.json')))
            progress.review(index)
            progress.advance(index)
            continue
        if record['status'] not in ('COLLECTED', 'QUALITY_REQUIRES_REVIEW'):
            if record['status'] == 'EMPTY_REQUIRES_REVIEW' and suspension.evidence_for(task):
                verify_checkpoint(record)
                sent = suspension.request(plan, task, record)
                sent_path = root / 'sent' / (name + '.json')
                if sent_path.exists() and read_json(sent_path) != sent:
                    raise ValueError('empty sent identity changed')
                flow.save(sent_path, sent)
                remote_json(sftp, remote_root + '/requests/' + name + '.json', sent)
                ack = get_remote(sftp, remote_root + '/acks/' + name + '.json')
                if ack is None:
                    return {'status': 'WAITING_FOR_ACK', 'task': name}
                flow.validate_ack(ack, sent)
                if ack['payload']['status'] != 'BACKFILL_EMPTY_VERIFIED':
                    raise ValueError('expected empty ACK')
                flow.save(confirmation, ack)
                cleanup(root, plan, task, record, ack)
                return {'status': 'EMPTY_DELIVERY_CONFIRMED', 'task': name}
            verify_checkpoint(record)
            value = quarantine(root, plan, task, record, record['status'])
            publish_review(sftp, remote_root, value)
            progress.review(index)
            progress.advance(index)
            return {'status': 'TASK_QUARANTINED', 'task': name, 'reason': value['reason']}
        sent_path = root / 'sent' / (name + '.json')
        if sent_path.exists():
            sent = read_json(sent_path)
            if any(sent.get(k) != v for k, v in expected.items()):
                raise ValueError('sent checkpoint identity mismatch')
            if not re.fullmatch(r'backfill_[0-9]{8}_[a-f0-9]{16}', sent.get('run_id', '')):
                raise ValueError('unsafe sent run id')
            ack = get_remote(sftp, remote_root + '/acks/' + name + '.json')
            if ack is not None:
                if priority_check:
                    priority_check()
                flow.validate_ack(ack, sent)
                flow.save(confirmation, ack)
                cleanup(root, plan, task, record, ack)
                return {'status': 'DELIVERY_CONFIRMED', 'task': name}
        else:
            if priority_check:
                priority_check()
            verify_checkpoint(record)
            try:
                ready = prepare(record['report_path'], root / 'delivery', frozen_plan=plan,
                                strict_opening=True)
            except SourceReviewRequired as exc:
                value = quarantine(root, plan, task, record, str(exc), exc.details)
                publish_review(sftp, remote_root, value)
                progress.review(index)
                progress.advance(index)
                return {'status': 'TASK_QUARANTINED', 'task': name, 'reason': str(exc), 'details': exc.details}
            manifest = read_json(ready / 'manifest.json')
            sent = dict(expected, run_id=manifest['run_id'], manifest_sha256=sha256_file(ready / 'manifest.json'))
            flow.save(sent_path, sent)
        # Idempotent resend after an interrupted upload; keeps the original run identity.
        ready = root / 'delivery' / 'ready' / sent['run_id']
        published = get_remote(sftp, remote_root + '/requests/' + name + '.json')
        if published is not None:
            if published != sent:
                raise ValueError('published request identity changed')
            return {'status': 'WAITING_FOR_ACK', 'task': name}
        publisher.publish(ready)
        if priority_check:
            priority_check()
        remote_json(sftp, remote_root + '/requests/' + name + '.json', sent)
        return {'status': 'WAITING_FOR_ACK', 'task': name}
    return {'status': 'BACKFILL_REQUIRES_REVIEW' if progress.review_count else 'BACKFILL_COMPLETE',
            'review_count': progress.review_count}


def linux_cycle(root, approved_plan, environ, importer=run_one, progress=None):
    root = Path(root)
    plan = flow.load_plan(approved_plan)
    progress = progress or StreamProgress(root, plan, 'linux')
    if progress.plan_sha != flow.canonical(plan):
        raise ValueError('worker plan changed')
    if not (root / 'plan.json').exists():
        return {'status': 'WAITING_FOR_PLAN'}
    day_mode = (root / 'day_mode.json').exists()
    if day_mode and read_json(root / 'day_mode.json') != {
            'runtime': flow.DAY_RUNTIME_VERSION, 'plan_sha256': flow.canonical(plan)}:
        raise ValueError('day mode identity changed')
    stat = (root / 'plan.json').stat()
    signature = (stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size)
    if progress.remote_plan_signature != signature:
        if read_json(root / 'plan.json') != plan:
            raise ValueError('remote plan differs from approved plan')
        progress.remote_plan_signature = signature

    def priority():
        try:
            reason = flow.permit_reason(read_json(root / 'permit.json'), plan)
        except (OSError, ValueError, KeyError, TypeError):
            reason = 'COORDINATION_UNAVAILABLE'
        if reason:
            raise DailyWorkPending(reason)

    if day_mode:
        progress.deferred.clear()
        progress.review_count = 0
        from .stream_day_runtime import linux_cycle as linux_day_cycle
        return linux_day_cycle(root, plan, environ, importer, priority)

    for index in progress.indices(plan):
        task = plan['tasks'][index]
        name = flow.key(task)
        from .stream_day_runtime import linux_task
        day_result = linux_task(root, plan, task, environ, importer, priority)
        if day_result is not None:
            if day_result['status'] == 'DAY_MEMBER_ALREADY_ACKED':
                progress.resolved(index)
                progress.advance(index)
                continue
            if day_result['status'] == 'WAITING_FOR_DAY_REQUEST':
                progress.review(index)
                progress.advance(index)
                continue
            return day_result
        request = root / 'requests' / (name + '.json')
        group_mapping = root/'group_members'/(name+'.json')
        if group_mapping.exists():
            from .backfill_group_protocol import validate_request, publish_group, member_payload
            group_request = read_json(group_mapping)
            validate_request(group_request, plan)
            if request.exists():
                raise ValueError('task has both single and group request')
            committed = root/'group_requests'/(group_request['run_id']+'.json')
            if not committed.exists():
                return {'status': 'WAITING_FOR_GROUP_REQUEST', 'task': name}
            if read_json(committed) != group_request:
                raise ValueError('committed group request changed')
            ack_path = root/'acks'/(name+'.json')
            if ack_path.exists():
                ack = read_json(ack_path)
                member = next(m for m in group_request['descriptor']['members'] if flow.key(m) == name)
                flow.validate_ack(ack, flow.identity(plan, task, member['report_sha256']))
                if ack['payload'] != member_payload(group_request, member, ack['payload']['receipt_sha256']):
                    raise ValueError('group ACK request mismatch')
                progress.resolved(index)
                progress.advance(index)
                continue
            try:
                return publish_group(root, plan, group_request, root/'incoming'/group_request['run_id'],
                                     environ, importer=importer, priority_check=priority)
            except DailyWorkPending as exc:
                return {'status': 'WAITING_FOR_DAILY', 'reason': str(exc)}
        if not request.exists():
            if day_mode:
                progress.review(index)
                progress.advance(index)
                continue
            review_path = root / 'reviews' / (name + '.json')
            if review_path.exists():
                review = read_json(review_path)
                expected = flow.identity(plan, task, review['report_sha256'])
                if review.get('status') != 'REVIEW_REQUIRED' or any(review.get(k) != v for k, v in expected.items()):
                    raise ValueError('remote review identity mismatch')
                progress.review(index)
                progress.advance(index)
                continue
            windows = root / 'windows_status.json'
            if windows.exists():
                observed = read_json(windows)
                updated = observed.get('updated_epoch')
                if (type(updated) in (int, float) and
                        -5 <= time.time() - updated <= 60):
                    return {'status': 'WAITING_FOR_WINDOWS', 'task': name,
                            'windows': observed}
            return {'status': 'WAITING_FOR_DELIVERY', 'task': name}
        sent = read_json(request)
        expected = flow.identity(plan, task, sent['report_sha256'])
        if any(sent.get(k) != v for k, v in expected.items()):
            raise ValueError('request plan identity mismatch')
        if not re.fullmatch(r'backfill_[0-9]{8}_[a-f0-9]{16}', sent['run_id']):
            raise ValueError('unsafe request run id')
        ack_path = root / 'acks' / (name + '.json')
        if ack_path.exists():
            flow.validate_ack(read_json(ack_path), sent)
            progress.resolved(index)
            progress.advance(index)
            continue
        if sent.get('kind') == 'SUSPENSION_EMPTY':
            suspension.validate_request(sent)
            guard = SimpleNamespace(priority_check=priority,
                                    daily_queue_path=Path(environ['QMT_DAILY_LINUX_QUEUE_FILE']),
                                    daily_incoming_root=Path(environ['QMT_DAILY_LINUX_INCOMING_ROOT']))
            try:
                BackfillCurrentStateAdapter.ensure_daily_idle(guard)
            except DailyWorkPending as exc:
                return {'status': 'WAITING_FOR_DAILY', 'reason': str(exc)}
            receipt = dict(sent, status='BACKFILL_EMPTY_VERIFIED', database_written=False)
            receipt_path = root / 'receipts' / (name + '_empty.json')
            if receipt_path.exists() and read_json(receipt_path) != receipt:
                raise ValueError('empty receipt changed')
            flow.save(receipt_path, receipt)
            try:
                BackfillCurrentStateAdapter.ensure_daily_idle(guard)
            except DailyWorkPending as exc:
                return {'status': 'WAITING_FOR_DAILY', 'reason': str(exc)}
            payload = dict(receipt, receipt_sha256=sha256_file(receipt_path))
            flow.save(ack_path, {'payload': payload, 'sha256': flow.canonical(payload)})
            return {'status': 'EMPTY_ACK_PUBLISHED', 'task': name}
        delivery = root / 'incoming' / sent['run_id']
        if sha256_file(delivery / 'manifest.json') != sent['manifest_sha256']:
            raise ValueError('request manifest changed')
        if read_json(delivery / 'manifest.json')['source_manifest_sha256'] != sent['report_sha256']:
            raise ValueError('request source identity changed')
        result = importer(delivery, BackfillScope(task['date'], (task['symbol'],)), environ,
                          execute=True, receipt_root=root / 'receipts', cleanup_intermediates=True,
                          frozen_plan=plan, priority_check=priority)
        if result['status'] != 'BACKFILL_VERIFIED':
            return result
        receipt = read_json(result['receipt_path'])
        if (sha256_file(result['receipt_path']) != result['receipt_sha256'] or
                receipt['run_id'] != sent['run_id'] or receipt['manifest_sha256'] != sent['manifest_sha256'] or
                receipt['scope'] != BackfillScope(task['date'], (task['symbol'],)).evidence() or
                receipt['audit'].get('status') != 'PASS' or not receipt['audit'].get('ack_eligible')):
            raise ValueError('receipt validation failed')
        payload = dict(sent, status='BACKFILL_VERIFIED', receipt_sha256=result['receipt_sha256'])
        ack = {'payload': payload, 'sha256': flow.canonical(payload)}
        flow.save(ack_path, ack)
        return {'status': 'ACK_PUBLISHED', 'task': name}
    return {'status': 'BACKFILL_REQUIRES_REVIEW' if progress.review_count else 'BACKFILL_COMPLETE',
            'review_count': progress.review_count}


def _main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=['windows', 'linux'])
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--plan', type=Path)
    parser.add_argument('--calendar', type=Path)
    parser.add_argument('--follow', action='store_true')
    parser.add_argument('--retry-reviews', action='store_true', help='Recheck quarantined tasks once; restart Linux worker too')
    parser.add_argument('--group-size', type=int, choices=(1, 2, 5, 10), default=1)
    parser.add_argument('--day-mode', action='store_true')
    args = parser.parse_args(argv)
    if args.mode == 'linux' and not args.plan:
        parser.error('--plan is required on Linux')
    if args.mode == 'windows' and not args.calendar:
        parser.error('--calendar is required on Windows')
    with SingleWriterGuard(args.root / 'worker.lock'):
        from .stream_heartbeat import Heartbeat
        plan = flow.load_plan(args.plan if args.mode == 'linux' else args.root/'plan.json')
        progress = StreamProgress(args.root, plan, args.mode)
        context = nullcontext(None)
        if args.mode == 'linux':
            flow.save(args.root/'runtime.json', {'runtime': flow.RUNTIME_VERSION, 'plan_sha256': flow.canonical(plan)})
            flow.save(args.root/'day_runtime.json', {'runtime': flow.DAY_RUNTIME_VERSION,
                                                     'plan_sha256': flow.canonical(plan)})
        else:
            env = dict(os.environ)
            remote_root = env['QMT_BACKFILL_STREAM_REMOTE_ROOT'].rstrip('/')
            if (not remote_root.startswith('/') or remote_root == '/' or
                    posixpath.normpath(remote_root) != remote_root or
                    remote_root == env['QMT_SFTP_REMOTE_ROOT'].rstrip('/')):
                raise ValueError('separate absolute stream remote root required')
            env['QMT_SFTP_REMOTE_ROOT'] = remote_root + '/incoming'
            config = config_from_environment(env)
            def connector():
                ssh, sftp = connect_sftp(config)
                sftp.get_channel().settimeout(20)
                return ssh, sftp
            def policy():
                return daily_permission(Path(env['QMT_DAILY_WINDOWS_QUEUE_FILE']), args.calendar,
                                        Path(env['QMT_DAILY_WINDOWS_ACK_ROOT']))
            context = Heartbeat(args.root, plan, remote_root, connector, policy, remote_json, get_remote)
            if args.day_mode:
                from ..collection.backfill_shared_source import FORMATS
                context.source_formats = FORMATS
        failures = 0
        day_window_dates = None
        if args.mode == 'windows' and args.day_mode:
            from .stream_day_confirmation import DayConfirmationWorker
            confirmation_context = DayConfirmationWorker(
                args.root, plan, remote_root, connector, lambda: heartbeat.check())
        else:
            confirmation_context = nullcontext(None)
        with (timing.session(args.root, args.mode, flow.canonical(plan), args.group_size),
              context as heartbeat, confirmation_context as confirmation_worker):
            last_printed = None
            last_printed_epoch = 0.0
            while True:
                cycle_started = time.monotonic()
                try:
                    if args.mode == 'linux':
                        result = linux_cycle(args.root, args.plan, os.environ, progress=progress)
                    else:
                        heartbeat.check()
                        if confirmation_worker is not None:
                            confirmation_worker.check()
                        if args.day_mode and day_window_dates is None:
                            (day_window_dates, day_completed_cache,
                             day_compacted_cache) = load_day_window_compaction_state(
                                 args.root, plan)
                            confirmation_worker.start(day_window_dates,
                                                      day_completed_cache,
                                                      day_compacted_cache)
                        ssh, sftp = connector()
                        try:
                            if args.day_mode:
                                from .stream_day_runtime import windows_cycle as day_windows_cycle
                                def day_priority_check():
                                    heartbeat.check()
                                    confirmation_worker.check()
                                class DayPriorityPublisher(BackfillSftpPublisher):
                                    def _put_atomic(self, *values, **options):
                                        day_priority_check()
                                        return super()._put_atomic(*values, **options)
                                publisher = DayPriorityPublisher(sftp, posixpath.join(remote_root, 'incoming'))
                                def day_progress(event):
                                    value = dict(event, cycle_elapsed_seconds=round(
                                        time.monotonic() - cycle_started, 3))
                                    status = coordination_status(value, 'windows')
                                    retry.snapshot(args.root / 'windows_status.json', status)
                                    retry.snapshot(args.root / 'worker_status.json', value)
                                    try:
                                        with timing.stage('day_progress_remote',
                                                          date=event.get('date')):
                                            remote_json(sftp, remote_root + '/windows_status.json',
                                                        status, immutable=False)
                                    except OSError as exc:
                                        retry.notice('DAY_PROGRESS_REMOTE_WRITE_WAIT', exc,
                                                     date=event.get('date'))
                                    try:
                                        print(json.dumps(value), flush=True)
                                    except OSError as exc:
                                        retry.notice('DAY_PROGRESS_CONSOLE_WRITE_WAIT', exc,
                                                     date=event.get('date'))
                                day_completed_cache, day_compacted_cache = (
                                    confirmation_worker.completion_snapshot())
                                result = day_windows_cycle(args.root, plan, sftp, remote_root,
                                                           publisher, day_priority_check,
                                                           progress=day_progress,
                                                           completed_cache=day_completed_cache,
                                                           compacted_cache=day_compacted_cache,
                                                           role='publish')
                            else:
                                result = windows_cycle(args.root, sftp, remote_root, None, progress=progress,
                                                       managed_permit=True, retry_reviews=args.retry_reviews,
                                                       priority_check=heartbeat.check, group_size=args.group_size)
                            status = coordination_status(result, 'windows')
                            flow.save(args.root / 'windows_status.json', status)
                            remote_json(sftp, remote_root + '/windows_status.json',
                                        status, immutable=False)
                            linux_status = get_remote(
                                sftp, remote_root + '/linux_status.json')
                            if linux_status is not None:
                                flow.save(args.root / 'linux_status.json', linux_status)
                        finally:
                            sftp.close()
                            ssh.close()
                    failures = 0
                except DailyWorkPending as exc:
                    result = {'status': 'PAUSED', 'reason': str(exc)}
                except Exception as exc:
                    if not retry.retryable(exc):
                        persist_stopped_status(args.root, args.mode, exc)
                        raise
                    failures += 1
                    result = {'status': 'RECOVERY_WAIT', 'attempt': failures,
                              'retry_seconds': retry.delay(failures),
                              'error_type': type(exc).__name__}
                    retry.notice('RECOVERY_WAIT', exc, side=args.mode,
                                 attempt=failures, retry_seconds=retry.delay(failures))
                result['cycle_elapsed_seconds'] = round(time.monotonic() - cycle_started, 3)
                if args.mode == 'linux':
                    retry.snapshot(args.root / 'linux_status.json',
                              coordination_status(result, 'linux'))
                timing.emit(dict(kind='cycle', end_epoch=time.time(), elapsed_seconds=result['cycle_elapsed_seconds'],
                                 status=result['status'], task=result.get('task'), run_id=result.get('run_id'),
                                 members=result.get('members')))
                try:
                    progress.snapshot()
                except OSError as exc:
                    if not retry.retryable(exc):
                        raise
                    retry.notice('PROGRESS_WRITE_WAIT', exc)
                retry.snapshot(args.root / 'worker_status.json', result)
                printable = {key: value for key, value in result.items()
                             if key != 'cycle_elapsed_seconds'}
                signature = flow.canonical(printable)
                now = time.time()
                if signature != last_printed or now - last_printed_epoch >= 60:
                    try:
                        print(json.dumps(result), flush=True)
                    except OSError:
                        pass
                    last_printed = signature
                    last_printed_epoch = now
                if not args.follow or result['status'] in {'BACKFILL_COMPLETE', 'DAY_WINDOW_COMPLETE'}:
                    return
                delay = retry.delay(failures) if failures else (1 if result['status'] in {
                    'DELIVERY_CONFIRMED', 'EMPTY_DELIVERY_CONFIRMED', 'CLEANED', 'TASK_QUARANTINED',
                    'ACK_PUBLISHED', 'EMPTY_ACK_PUBLISHED', 'GROUP_ACKS_PUBLISHED',
                    'GROUP_DELIVERY_CONFIRMED'} else 5)
                with timing.stage('poll_wait'):
                    time.sleep(delay)


def main(argv=None):
    import sys
    arguments = sys.argv[1:] if argv is None else argv
    attempts = 0
    try:
        while True:
            try:
                _main(arguments)
                break
            except Exception as exc:
                # Bootstrap files/connections may be busy before the cycle's
                # own retry loop has started. One-shot commands still fail.
                if '--follow' not in arguments or not retry.retryable(exc):
                    raise
                attempts += 1
                retry.notice('WORKER_RECOVERY_WAIT', exc, attempt=attempts,
                             retry_seconds=retry.delay(attempts))
                time.sleep(retry.delay(attempts))
        return 0
    except Exception as exc:
        message = str(exc)
        for name in ('CLICKHOUSE_PASSWORD', 'QMT_SFTP_PASSWORD', 'QMT_SFTP_PRIVATE_KEY_PASSPHRASE'):
            if os.environ.get(name):
                message = message.replace(os.environ[name], '[REDACTED]')
        print(json.dumps({'status': 'STOPPED_ERROR', 'error_type': type(exc).__name__,
                          'error': message}), flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
