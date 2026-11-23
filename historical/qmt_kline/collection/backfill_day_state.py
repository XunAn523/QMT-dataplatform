#coding:gbk
"""Durable day boundaries above existing stock/day ACKs (Python 3.6).

Mutations require the caller's exclusive collector/worker lock. This module
never imports data or deletes payloads. Day proofs aggregate verified member
ACKs; they are not a substitute for Linux import receipts.
"""
import os

from . import backfill_flow_state as flow
from .backfill_day_batch import select_days, backlog_reason

_DAY_TASK_INDEX_CACHE = {}


def _immutable(path, value):
    if os.path.exists(path):
        if flow.read(path) != value:
            raise ValueError('day evidence changed: ' + os.path.basename(path))
    else:
        flow.save(path, value)
    return value


def pin_window(root, plan, limit=20, max_pending_days=10):
    if type(max_pending_days) is not int or not 1 <= max_pending_days <= 10:
        raise ValueError('pending days must be between 1 and 10')
    days = select_days(plan, limit)
    window = {'contract': 'backfill_day_window_v1', 'task_id': plan['task_id'],
              'plan_sha256': flow.canonical(plan), 'day_limit': limit,
              'max_pending_days': max_pending_days,
              'dates': [day['date'] for day in days]}
    legacy_path = os.path.join(root, 'day_window.json')
    if os.path.exists(legacy_path):
        saved_legacy = flow.read(legacy_path)
        all_dates = flow.plan_days(plan)
        compatible_prefixes = (set(all_dates[:limit]), set(all_dates[-limit:]))
        if (saved_legacy.get('contract') != window['contract'] or
                saved_legacy.get('task_id') != window['task_id'] or
                saved_legacy.get('plan_sha256') != window['plan_sha256'] or
                saved_legacy.get('day_limit') != window['day_limit'] or
                saved_legacy.get('max_pending_days') != window['max_pending_days'] or
                set(saved_legacy.get('dates', [])) not in compatible_prefixes):
            raise ValueError('day evidence changed: day_window.json')
    else:
        _immutable(legacy_path, window)
    # Preserve the original acceptance window as immutable migration evidence,
    # then expose every frozen plan date through the rolling runtime.
    dates = sorted(flow.plan_days(plan), reverse=True)
    rolling = {'contract': 'backfill_day_rolling_window_v2',
               'task_id': plan['task_id'],
               'plan_sha256': flow.canonical(plan), 'batch_days': limit,
               'max_pending_days': max_pending_days, 'dates': dates}
    rolling_path = os.path.join(root, 'day_rolling_window.json')
    if os.path.exists(rolling_path):
        saved = flow.read(rolling_path)
        if (saved.get('contract') != rolling['contract'] or
                saved.get('task_id') != rolling['task_id'] or
                saved.get('plan_sha256') != rolling['plan_sha256'] or
                saved.get('batch_days') != rolling['batch_days'] or
                saved.get('max_pending_days') != rolling['max_pending_days'] or
                set(saved.get('dates', [])) != set(rolling['dates'])):
            raise ValueError('day evidence changed: day_rolling_window.json')
        return saved
    return _immutable(rolling_path, rolling)


def _window(root, plan):
    legacy = flow.read(os.path.join(root, 'day_window.json'))
    saved = pin_window(root, plan, legacy['day_limit'],
                       legacy['max_pending_days'])
    if saved.get('contract') != 'backfill_day_rolling_window_v2':
        raise ValueError('invalid rolling day window')
    # The sealed file may predate newest-first scheduling. Preserve it as
    # evidence, while runtime traversal always starts with the latest date.
    saved = dict(saved)
    saved['dates'] = sorted(saved['dates'], reverse=True)
    return saved


def runtime_window(root, plan):
    """Return the rolling window while retaining the first batch as evidence."""
    return dict(_window(root, plan))


def _tasks(root, plan, date):
    if plan.get('task_format') == flow.DERIVED_TASKS:
        dates = (plan.derived_tasks.days if isinstance(plan, flow.SealedPlan)
                 else flow.plan_days(plan))
        if date not in dates:
            raise ValueError('date outside rolling day window')
        return flow.day_tasks(plan, date)
    if isinstance(plan, flow.SealedPlan):
        plan_sha = flow.canonical(plan)
        index = _DAY_TASK_INDEX_CACHE.get(plan_sha)
        if index is None:
            index = {}
            for task in plan['tasks']:
                index.setdefault(task['date'], []).append(task)
            if len(_DAY_TASK_INDEX_CACHE) >= 2:
                _DAY_TASK_INDEX_CACHE.clear()
            _DAY_TASK_INDEX_CACHE[plan_sha] = index
        result = index.get(date)
        if result is None:
            raise ValueError('date outside rolling day window')
    else:
        if date not in _window(root, plan)['dates']:
            raise ValueError('date outside rolling day window')
        result = [task for task in plan['tasks'] if task['date'] == date]
    return [dict(task) for task in result]


def _reservation(root, plan, date):
    return {'contract': 'backfill_day_reservation_v1',
            'plan_sha256': flow.canonical(plan), 'date': date,
            'tasks': _tasks(root, plan, date)}


def remaining_tasks(root, plan, date):
    """Old verified tasks need neither source files nor reacquisition."""
    result = []
    for task in _tasks(root, plan, date):
        name = flow.key(task) + '.json'
        marker = os.path.join(root, 'tasks', name)
        if os.path.exists(marker):
            record = flow.read(marker)
            if (record.get('date'), record.get('symbol')) != (task['date'], task['symbol']):
                raise ValueError('day task identity changed')
            if flow.confirmed(root, plan, task, record):
                continue
        elif os.path.exists(os.path.join(root, 'confirmed', name)):
            raise ValueError('ACK without task checkpoint')
        result.append(task)
    return result


def _proof(root, plan, date):
    """Recompute complete coverage, including old single/empty/group ACKs."""
    members = []
    compact_confirmation_shas = set()
    reference_cache = {}
    for task in _tasks(root, plan, date):
        name = flow.key(task) + '.json'
        marker = os.path.join(root, 'tasks', name)
        ack_path = os.path.join(root, 'confirmed', name)
        if not os.path.exists(marker) or not os.path.exists(ack_path):
            return None
        record, ack = flow.read(marker), flow.read(ack_path)
        if (record.get('date'), record.get('symbol')) != (task['date'], task['symbol']):
            raise ValueError('day task identity changed')
        if ack.get('contract') == flow.DAY_ACK_REFERENCE_CONTRACT:
            flow.validate_day_ack_reference(
                root, plan, task, record, ack, cache=reference_cache)
            ack_sha256 = ack['ack_sha256']
        elif ack.get('contract') == flow.COMPACT_CONFIRMATION_CONTRACT:
            flow.validate_compact_confirmation(
                root, plan, task, record, ack, allow_missing_day=True)
            ack_sha256 = ack['ack_sha256']
            compact_confirmation_shas.add(ack['day_confirmation_sha256'])
        else:
            flow.validate_ack(ack, flow.identity(plan, task, record['report_sha256']))
            ack_sha256 = ack['sha256']
        members.append(dict(task, report_sha256=record['report_sha256'],
                            ack_sha256=ack_sha256))
    payload = {'contract': 'backfill_day_members_v1',
               'status': 'DAY_MEMBERS_VERIFIED', 'task_id': plan['task_id'],
               'plan_sha256': flow.canonical(plan), 'date': date, 'members': members}
    result = {'payload': payload, 'sha256': flow.canonical(payload)}
    if compact_confirmation_shas and compact_confirmation_shas != {flow.canonical(result)}:
        raise ValueError('compact confirmations do not rebuild the day proof')
    return result


def confirmed_day(root, plan, date):
    marker = os.path.join(root, 'day_confirmed', date + '.json')
    if not os.path.exists(marker):
        return False
    confirmation = flow.read(marker)
    compacted = os.path.join(root, 'day_source_cleanup', date + '.json')
    if os.path.exists(compacted):
        cleanup = flow.read(compacted)
        if (cleanup.get('contract') != 'backfill_day_source_cleanup_v1' or
                cleanup.get('task_id') != plan['task_id'] or
                cleanup.get('plan_sha256') != flow.canonical(plan) or
                cleanup.get('date') != date or
                cleanup.get('day_confirmation_sha256') != flow.canonical(confirmation) or
                not isinstance(cleanup.get('sources'), list) or
                cleanup.get('sources') != sorted(set(cleanup['sources']))):
            raise ValueError('day source cleanup evidence changed')
        if cleanup.get('status') == 'CLEANED':
            return True
    expected = _proof(root, plan, date)
    if expected is None or confirmation != expected:
        raise ValueError('day confirmation no longer matches member ACKs')
    return exports_cleaned(root, date)


def confirm_day(root, plan, date):
    """Commit the aggregate proof only after every member is verified."""
    if confirmed_day(root, plan, date):
        confirmation = flow.read(os.path.join(root, 'day_confirmed', date + '.json'))
        return {'status': 'DAY_MEMBERS_VERIFIED', 'date': date,
                'members': len(confirmation['payload']['members'])}
    expected = _reservation(root, plan, date)
    path = os.path.join(root, 'day_reserved', date + '.json')
    if not os.path.exists(path) or flow.read(path) != expected:
        raise ValueError('day was not reserved')
    proof = _proof(root, plan, date)
    if proof is None:
        return {'status': 'WAITING_FOR_DAY_MEMBERS', 'date': date}
    if not exports_cleaned(root, date):
        return {'status': 'WAITING_FOR_DAY_CLEANUP', 'date': date}
    _immutable(os.path.join(root, 'day_confirmed', date + '.json'), proof)
    return {'status': 'DAY_MEMBERS_VERIFIED', 'date': date,
            'members': len(proof['payload']['members'])}


def member_source_released(marker):
    """ACK permits delivery release; shared source retention is explicit."""
    return (marker.get('status') == 'CLEANED' or
            (marker.get('status') == 'RETAINED' and
             marker.get('disposition') == 'DAY_SHARED_SOURCE' and
             isinstance(marker.get('batch_sha256'), str) and
             len(marker['batch_sha256']) == 64))


def exports_cleaned(root, date):
    """Native day ACKs do not mean CSV/Parquet cleanup is complete."""
    day_name = delivery_key(root, date) + '.json'
    request_path = os.path.join(root, 'day_requests', day_name)
    if not os.path.exists(request_path):
        return True  # Preserve legacy evidence semantics.
    request = flow.read(request_path)
    for member in request['descriptor']['members']:
        name = flow.key(member) + '.json'
        clean_path = os.path.join(root, 'cleanup', name)
        ack_path = os.path.join(root, 'confirmed', name)
        if not os.path.exists(clean_path) or not os.path.exists(ack_path):
            return False
        clean, ack = flow.read(clean_path), flow.read(ack_path)
        ack_sha256 = (ack.get('ack_sha256')
                      if ack.get('contract') in (
                          flow.COMPACT_CONFIRMATION_CONTRACT,
                          flow.DAY_ACK_REFERENCE_CONTRACT)
                      else ack.get('sha256'))
        if clean.get('ack_sha256') != ack_sha256:
            raise ValueError('day cleanup ACK identity changed')
        if not member_source_released(clean):
            return False
    clean_path = os.path.join(root, 'day_cleanup', day_name)
    if not os.path.exists(clean_path):
        return False
    clean = flow.read(clean_path)
    if clean.get('request_sha256') != flow.canonical(request):
        raise ValueError('day cleanup request changed')
    return clean.get('status') == 'CLEANED'


def delivery_key(root, date):
    path = os.path.join(root, 'day_rounds', date + '.json')
    if not os.path.exists(path):
        return date
    saved = flow.read(path)
    if saved.get('date') != date or type(saved.get('round')) is not int or saved['round'] < 1:
        raise ValueError('invalid day supplement cursor')
    previous_key = date if saved['round'] == 1 else date + '_%04d' % (saved['round'] - 1)
    if saved.get('previous_key') != previous_key:
        raise ValueError('day supplement predecessor changed')
    previous = flow.read(os.path.join(root, 'day_requests', previous_key + '.json'))
    if flow.canonical(previous) != saved.get('previous_request_sha256'):
        raise ValueError('day supplement predecessor evidence changed')
    return date + '_%04d' % saved['round']


def advance_delivery(root, plan, date):
    """Retain immutable previous requests; only retry their excluded members."""
    if not exports_cleaned(root, date):
        return False
    name = delivery_key(root, date)
    path = os.path.join(root, 'day_requests', name + '.json')
    if not os.path.exists(path) or not remaining_tasks(root, plan, date):
        return False
    previous = flow.read(path)
    if previous.get('plan_sha256') != flow.canonical(plan):
        raise ValueError('supplement plan changed')
    number = 1 if name == date else int(name.rsplit('_', 1)[1]) + 1
    flow.save(os.path.join(root, 'day_rounds', date + '.json'), {
        'date': date, 'round': number, 'previous_key': name,
        'previous_request_sha256': flow.canonical(previous)})
    return True


def reserve_day(root, plan, date, completed_dates=None):
    """Reserve before any download; partial/review days retain their slot."""
    window = _window(root, plan)
    expected = _reservation(root, plan, date)
    active = []
    directory = os.path.join(root, 'day_reserved')
    for name in os.listdir(directory) if os.path.isdir(directory) else []:
        if not name.endswith('.json'):
            continue
        reserved_date = name[:-5]
        if completed_dates is not None and reserved_date in completed_dates:
            continue
        if flow.read(os.path.join(directory, name)) != _reservation(root, plan, reserved_date):
            raise ValueError('day reservation changed')
        if not confirmed_day(root, plan, reserved_date):
            remaining = remaining_tasks(root, plan, reserved_date)
            deferred = bool(remaining)
            retry_path = os.path.join(root, 'collection_retries', reserved_date + '.json')
            retry_tasks = set()
            if os.path.exists(retry_path):
                pending = flow.read(retry_path)
                if pending.get('date') != reserved_date:
                    raise ValueError('collection retry identity changed')
                retry_tasks = {flow.key(task) for task in pending.get('pending', [])}
            for task in remaining:
                marker = os.path.join(root, 'tasks', flow.key(task) + '.json')
                if not os.path.exists(marker) and flow.key(task) in retry_tasks:
                    continue
                if not os.path.exists(marker) or not flow.review_pending(
                        root, plan, task, flow.read(marker)):
                    deferred = False
                    break
            # Review-only days consume the separate review/spool safety gates,
            # not one of the ten ACK pipeline slots.
            if not deferred:
                active.append(reserved_date)
        elif completed_dates is not None:
            completed_dates.add(reserved_date)
    reason = backlog_reason(active, date, window['max_pending_days'])
    if reason:
        return {'status': 'PAUSED', 'reason': reason, 'date': date}
    _immutable(os.path.join(directory, date + '.json'), expected)
    return {'status': 'DAY_RESERVED', 'date': date}
