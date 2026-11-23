"""Prepare one sealed multi-symbol day delivery directly from source CSVs."""
import json
import io
from datetime import datetime
from pathlib import Path

import pandas as pd

from ..collection import backfill_day_state as day_state
from ..collection import backfill_flow_state as flow
from ..collection.holdings_backfill_collector import verify_checkpoint
from ..contracts.common import ADJUSTMENTS, read_json, sha256_file
from ..contracts.daily_import_contract import QMT_SOURCE_COLUMNS
from ..delivery.backfill_delivery_cli import SourceReviewRequired
from ..delivery.delivery_v2 import (build_delivery_v3_from_frames,
                                    canonical_universe_sha256,
                                    validate_delivery_v3)


def _completion(report_path, symbol, report=None):
    if report is not None and report.get('collection_completed_at') is not None:
        completed = report['collection_completed_at']
        if not isinstance(completed, str):
            raise ValueError('invalid source completion timestamp')
        value = datetime.fromisoformat(completed.replace('Z', '+00:00'))
        return value.replace(microsecond=value.microsecond // 1000 * 1000).isoformat()
    events = [json.loads(line) for line in (report_path.parent / 'events.jsonl').read_text().splitlines()
              if line]
    values = [event['timestamp'] for event in events
              if event.get('stage') == 'after_symbol' and event.get('symbol') == symbol]
    if len(values) != 1:
        raise ValueError('source completion timestamp missing or duplicated')
    value = datetime.fromisoformat(values[0].replace('Z', '+00:00'))
    return value.replace(microsecond=value.microsecond // 1000 * 1000).isoformat()


def _expected_routes(plan):
    return {(period, adjustment) for period in flow.plan_periods(plan)
            for adjustment in ADJUSTMENTS}


def _load_member(record, task, expected_routes, source_cache=None):
    from ..collection import backfill_shared_source as shared
    if source_cache is None:
        source_cache = {}
    verify_checkpoint(record, source_cache.setdefault('verified', {}))
    report_path = Path(record['report_path']).resolve(strict=True)
    report = read_json(report_path)
    symbol, date = task['symbol'], task['date']
    if (report.get('symbol'), report.get('target_date')) != (symbol, date):
        raise ValueError('day source identity changed')
    if report.get('status') != 'PROBE_COMPLETE_REQUIRES_REVIEW' or report.get(
            'completed_symbols') != [symbol]:
        raise ValueError('completed single-symbol report required')
    frames, empty_routes, missing_routes, seen = {}, [], [], set()
    for row in report['routes']:
        period, adjustment = row['route'].split('_')
        route = period, adjustment
        if route in seen or route not in expected_routes:
            raise ValueError('duplicate or unknown day source route')
        seen.add(route)
        rows = row.get('rows')
        empty, missing = row.get('empty'), row.get('missing')
        if (type(rows) is not int or rows < 0 or not isinstance(empty, list) or
                not isinstance(missing, list)):
            raise ValueError('invalid day source route coverage')
        if rows == 0:
            if ((empty, missing) not in (([symbol], []), ([], [symbol])) or
                    row.get('file') or row.get('sha256')):
                raise ValueError('invalid empty/missing day source evidence')
            (empty_routes if empty else missing_routes).append(row['route'])
            continue
        if empty or missing:
            raise ValueError('nonempty day source has empty/missing evidence')
        if report.get('source_format') in shared.FORMATS:
            path = shared.source_path(str(report_path), report, row)
            key = (path, row['sha256'])
            if key not in source_cache:
                source_cache[key] = Path(path).read_bytes()
            raw = source_cache[key]
            header, start, length = (row.get('header_bytes'), row.get('byte_start'),
                                     row.get('byte_length'))
            if (any(type(value) is not int or value < 0
                    for value in (header, start, length)) or
                    header > start or start + length > len(raw) or
                    len(raw) != row.get('bytes')):
                raise ValueError('shared source byte range changed')
            frame = pd.read_csv(io.BytesIO(raw[:header] + raw[start:start + length]),
                                dtype={'qmt_symbol': 'string', 'qmt_index': 'string',
                                       'stime': 'string'})
            if not frame['qmt_symbol'].eq(symbol).all():
                raise ValueError('shared source member changed')
        else:
            path = (report_path.parent / row['file']).resolve(strict=True)
            if path.parent != report_path.parent or path.is_symlink() or sha256_file(path) != row['sha256']:
                raise ValueError('day source CSV identity changed')
            frame = pd.read_csv(path, dtype={'qmt_symbol': 'string', 'qmt_index': 'string',
                                             'stime': 'string'})
        if len(frame) != rows:
            raise ValueError('day source CSV row count changed')
        frames[route] = frame
    labels = set(empty_routes + missing_routes)
    if (seen != expected_routes or
            (set(frames) | {tuple(label.split('_')) for label in labels}) != expected_routes):
        raise ValueError('planned day source routes required')
    return frames, _completion(report_path, symbol, report), sorted(empty_routes), sorted(missing_routes)


def prepare_day(root, frozen_plan, date, *, backend=None, priority_check=None):
    """Build one delivery for every currently unconfirmed data member of date."""
    root = Path(root).resolve()
    plan = flow.validate_plan(frozen_plan)
    expected_routes = _expected_routes(plan)
    collected_path = root / 'day_collected' / (date + '.json')
    collected = read_json(collected_path)
    tasks = day_state._tasks(str(root), plan, date)
    if collected.get('contract') == 'backfill_day_collected_v2':
        names = [flow.key(member) for member in collected.get('members', [])]
        if len(names) != len(set(names)) or not set(names) <= {flow.key(task) for task in tasks}:
            raise ValueError('partial day members outside plan')
        tasks = [task for task in tasks if flow.key(task) in set(names)]
    expected_members = []
    for task in tasks:
        record = read_json(root / 'tasks' / (flow.key(task) + '.json'))
        expected_members.append(dict(task, report_sha256=record['report_sha256']))
    contract = collected.get('contract')
    status = collected.get('status')
    if (contract not in ('backfill_day_collected_v1', 'backfill_day_collected_v2') or
            status not in ('DAY_COLLECTED', 'DAY_COLLECTION_PARTIAL') or
            (contract == 'backfill_day_collected_v1' and status != 'DAY_COLLECTED') or
            collected != {'contract': contract, 'status': status,
                     'date': date, 'plan_sha256': flow.canonical(plan),
                     'members': expected_members}):
        raise ValueError('day collected evidence changed')
    delivery_key = day_state.delivery_key(root, date)
    final_request = root / 'day_requests' / (delivery_key + '.json')
    if final_request.exists():
        request = read_json(final_request)
        from .backfill_day_protocol import validate_request
        validate_request(request, plan)
        for member in request['descriptor']['members']:
            record = read_json(root / 'tasks' / (flow.key(member) + '.json'))
            if record['report_sha256'] != member['report_sha256']:
                raise ValueError('pinned day member source changed')
        ready = root / 'delivery' / 'days' / 'ready' / request['run_id']
        validate_delivery_v3(ready, backend=backend, expected_task_kind='BACKFILL')
        if (sha256_file(ready / 'manifest.json') != request['manifest_sha256'] or
                read_json(ready / 'manifest.json')['source_manifest_sha256'] != request['source_sha256']):
            raise ValueError('pinned day delivery changed')
        return ready, request
    selected = []
    for task in tasks:
        record = read_json(root / 'tasks' / (flow.key(task) + '.json'))
        if not flow.confirmed(str(root), plan, task, record):
            selected.append((task, record))
    if not selected:
        raise ValueError('day has no unconfirmed data members')

    frames = {route: [] for route in expected_routes}
    members, completed = [], []
    empty_by_route = {route: [] for route in expected_routes}
    missing_by_route = {route: [] for route in expected_routes}
    source_cache, cached_batch = {}, None
    for task, record in selected:
        batch = str(Path(record['report_path']).parent.parent)
        if batch != cached_batch:
            source_cache.clear()
            cached_batch = batch
        if priority_check:
            priority_check()
        try:
            member_frames, timestamp, empty_routes, missing_routes = _load_member(
                record, task, expected_routes, source_cache)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            from ..collection.backfill_retry import retryable
            if retryable(exc):
                raise
            from .stream_backfill_pipeline import quarantine
            quarantine(root, plan, task, record,
                       'day member source integrity requires review',
                       {'error_type': type(exc).__name__, 'error': str(exc)})
            continue
        for route, frame in member_frames.items():
            frames[route].append(frame)
        for label in empty_routes:
            empty_by_route[tuple(label.split('_'))].append(task['symbol'])
        for label in missing_routes:
            missing_by_route[tuple(label.split('_'))].append(task['symbol'])
        member = dict(task, report_sha256=record['report_sha256'],
                      collection_completed_at=timestamp,
                      empty_routes=empty_routes, missing_routes=missing_routes)
        members.append(member)
        completed.append(timestamp)
    if not members:
        raise SourceReviewRequired('day has only isolated review members',
                                   {'date': date})
    frames = {route: (pd.concat(parts, ignore_index=True) if parts else
                      pd.DataFrame(columns=QMT_SOURCE_COLUMNS))
              for route, parts in frames.items()}
    descriptor = {'contract': 'backfill_day_delivery_v1',
                  'task_id': plan['task_id'], 'plan_sha256': flow.canonical(plan),
                  'date': date, 'members': members}
    descriptor_sha = flow.canonical(descriptor)
    run_id = 'backfill_' + date + '_' + descriptor_sha[:16]
    evidence = root / 'day_deliveries' / (delivery_key + '.json')
    request = {'contract': 'backfill_day_request_v1',
               'ack_transport': 'DAY_AGGREGATE_V1', 'task_id': plan['task_id'],
               'plan_sha256': flow.canonical(plan), 'date': date, 'run_id': run_id,
               'source_sha256': descriptor_sha, 'descriptor': descriptor}
    day_state._immutable(evidence, request)
    delivery_root = root / 'delivery' / 'days'
    ready = delivery_root / 'ready' / run_id
    if ready.exists():
        validate_delivery_v3(ready, backend=backend, expected_task_kind='BACKFILL')
        if read_json(ready / 'manifest.json')['source_manifest_sha256'] != descriptor_sha:
            raise ValueError('day delivery identity changed')
        request = dict(request, manifest_sha256=sha256_file(ready / 'manifest.json'))
        day_state._immutable(final_request, request)
        return ready, request
    from .backfill_delivery_recovery import recover_staging
    recovered = recover_staging(delivery_root, run_id, descriptor_sha, backend)
    if recovered is not None:
        request = dict(request, manifest_sha256=sha256_file(recovered / 'manifest.json'))
        day_state._immutable(final_request, request)
        return recovered, request
    symbols = [member['symbol'] for member in members]
    universe_sha = canonical_universe_sha256(symbols)
    source = {'run_id': run_id, 'target_trade_date': date,
              'collection_completed_at': max(completed), 'universe_count': len(symbols),
              'universe_sha256': universe_sha, 'acceptance_smoke': False,
              'routes': [{'period': period, 'adjustment': adjustment,
                          'empty_symbols': empty_by_route[(period, adjustment)],
                          'missing_symbols': missing_by_route[(period, adjustment)]}
                         for period, adjustment in sorted(expected_routes)]}
    universe = {'source': 'backfill',
                'sources': [{'name': 'BACKFILL_SYMBOLS', 'count': len(symbols)}],
                'symbols': symbols, 'selected_count': len(symbols), 'sha256': universe_sha,
                'generated_at': max(completed), 'acceptance_smoke': False}
    if priority_check:
        priority_check()
    ready = build_delivery_v3_from_frames(
        frames=frames, source_manifest=source,
        source_manifest_sha256=descriptor_sha, source_universe=universe,
        delivery_root=delivery_root, backend=backend,
        source_format='qmt_backfill_day_csv', task_kind='BACKFILL',
        priority_check=priority_check)
    request = dict(request, manifest_sha256=sha256_file(ready / 'manifest.json'))
    # Bind the manifest after construction in a separate immutable final marker.
    day_state._immutable(final_request, request)
    return ready, request
