#coding:gbk
"""Batch acquisition engine for day backfill; not a QMT strategy entry point.

The caller owns the VIP collector lock and supplies the admission/resource
check. No DAILY globals, locks, ledger or cache deletion are used here.
"""
import datetime as dt
import json
import os
import time
import uuid

from . import backfill_flow_state as flow
from .backfill_retry import QmtCallFailed, notice
from . import backfill_shared_source as shared

_DAY_SELECTION_CACHE = {}
_BATCH_DIRECTORY_DIGEST_CHARS = 24


def _batch_root(output_root, identity):
    # Keep QMT Python 3.6 atomic temporary paths below legacy Windows MAX_PATH.
    # batch.json retains and verifies the full plan/task identity.
    digest = flow.canonical(identity)[:_BATCH_DIRECTORY_DIGEST_CHARS]
    return os.path.join(str(output_root), 'batch_' + digest)


def select_days(plan, limit=20):
    """A fixed newest-first prefix of planned dates, never a restart allowance."""
    flow.validate_plan(plan)
    if type(limit) is not int or limit < 1:
        raise ValueError('day limit must be a positive integer')
    cache_key = (flow.canonical(plan), limit)
    if isinstance(plan, flow.SealedPlan) and cache_key in _DAY_SELECTION_CACHE:
        return [{'date': item['date'], 'tasks': [dict(task) for task in item['tasks']]}
                for item in _DAY_SELECTION_CACHE[cache_key]]
    if plan.get('task_format') == flow.DERIVED_TASKS:
        dates = sorted(flow.plan_days(plan), reverse=True)[:limit]
        selected = {date: [dict(task) for task in flow.day_tasks(plan, date)]
                    for date in dates}
    else:
        dates = sorted(set(task['date'] for task in plan['tasks']), reverse=True)[:limit]
        selected = {date: [] for date in dates}
        for task in plan['tasks']:
            if task['date'] in selected:
                selected[task['date']].append(dict(task))
    result = [{'date': date, 'tasks': selected[date]} for date in dates]
    if isinstance(plan, flow.SealedPlan):
        if len(_DAY_SELECTION_CACHE) >= 4:
            _DAY_SELECTION_CACHE.clear()
        _DAY_SELECTION_CACHE[cache_key] = result
    return [{'date': item['date'], 'tasks': [dict(task) for task in item['tasks']]}
            for item in result]


def backlog_reason(active_dates, next_date, max_days=10):
    """Finish an already reserved day, but never start an eleventh day.

    Active dates must include reserved, partially collected and unverified
    days. A quality review is NOT a completed day and must remain active.
    """
    if type(max_days) is not int or max_days < 1:
        raise ValueError('invalid unconfirmed day limit')
    dates = set(active_dates)
    return ('BACKLOG_DAYS' if next_date not in dates and len(dates) >= max_days
            else None)


def acquire_batch(C, plan, tasks, output_root, helpers, inspector, downloader,
                  check, max_symbols=10, max_attempts=2, sleep=time.sleep,
                  progress=None, source_format=None):
    """Read each route once for up to forty symbols, with durable route resume.

    Returned per-symbol reports preserve the existing strict conversion
    contract. This function neither publishes task checkpoints nor ACKs.
    The integration must publish the day only after every intended member
    is accounted for. Calls are synchronous; checks cannot preempt QMT.
    """
    flow.validate_plan(plan)
    if (type(max_symbols) is not int or not 1 <= max_symbols <= 40 or
            max_attempts != 2 or
            not tasks or len(tasks) > max_symbols):
        raise ValueError('invalid read batch size')
    symbols = [task['symbol'] for task in tasks]
    date = tasks[0]['date']
    if (symbols != sorted(set(symbols)) or any(task['date'] != date or
            not flow.contains_task(plan, task) for task in tasks)):
        raise ValueError('batch must be unique same-day frozen tasks')
    identity = {'contract': 'backfill_day_batch_v1',
                'plan_sha256': flow.canonical(plan), 'tasks': tasks}
    if source_format is not None:
        if source_format not in shared.FORMATS:
            raise ValueError('unsupported batch source format')
        identity['source_format'] = source_format
    root = _batch_root(output_root, identity)
    if os.path.islink(str(output_root)) or os.path.islink(root):
        raise ValueError('unsafe batch directory')
    os.makedirs(root, exist_ok=True)
    manifest_path = os.path.join(root, 'batch.json')
    if os.path.exists(manifest_path):
        if flow.read(manifest_path) != identity:
            raise ValueError('batch identity changed')
    else:
        flow.save(manifest_path, identity)

    def invoke(operation, context):
        last = None
        for attempt in range(1, max_attempts + 1):
            check()
            started = time.monotonic()
            if progress:
                progress(dict(context, event='CALL_START', attempt=attempt,
                              started_epoch=time.time()))
            try:
                result = operation()
            except Exception as exc:
                last = exc
            else:
                elapsed = time.monotonic() - started
                if progress:
                    progress(dict(context, event='CALL_COMPLETE', attempt=attempt,
                                  elapsed_seconds=elapsed))
                check()
                if elapsed > 60:
                    notice('QMT_CALL_SLOW', elapsed_seconds=round(elapsed, 3),
                           **context)
                return result
            if progress:
                progress(dict(context, event='CALL_RETRY', attempt=attempt,
                              error_type=type(last).__name__))
            if attempt < max_attempts:
                sleep(1.0)
        raise QmtCallFailed(str(last)) from last

    # A completed route is immutable. Missing exports never count as success.
    periods = flow.plan_periods(plan)
    routes = [route for route in helpers.ROUTES if route[0] in periods]
    if (len(routes) != len(periods) * 3 or
            len(set((r[0], r[2]) for r in routes)) != len(routes)):
        raise ValueError('three unique adjustment routes per period required')
    records = {symbol: [] for symbol in symbols}
    acquisition_times = []
    missing_routes = []
    for route in routes:
        label = route[0] + '_' + route[2]
        marker = os.path.join(root, label + '.json')
        if not os.path.exists(marker):
            missing_routes.append(route)
            continue
        saved = flow.read(marker)
        if saved.get('symbols') != symbols or saved.get('route') != label:
            raise ValueError('route checkpoint identity changed')
        if [r.get('symbol') for r in saved['records']] != symbols:
            raise ValueError('route checkpoint membership changed')
        acquisition_times.append(saved['acquired_at'])
        verified_files = set()
        for record in saved['records']:
            if record.get('route') != label:
                raise ValueError('route checkpoint label changed')
            if record.get('file'):
                if source_format in shared.FORMATS:
                    path = shared.safe_child(root, record['file'])
                elif record['file'] != label + '.csv':
                    raise ValueError('unsafe route file')
                else:
                    path = os.path.join(root, record['symbol'], record['file'])
                if (os.path.islink(os.path.dirname(path)) or os.path.islink(path) or
                        ((path, record['sha256']) not in verified_files and
                         flow.digest(path) != record['sha256'])):
                    raise ValueError('batch CSV changed')
                verified_files.add((path, record['sha256']))
            records[record['symbol']].append(record)

    if missing_routes:
        # Cache can disappear between QMT restarts: repeat downloads before
        # remaining reads, but do not reread/rewrite already committed routes.
        for period, qmt_period in helpers.BASE_PERIODS:
            if period not in periods:
                continue
            for symbol in symbols:
                invoke(lambda s=symbol, p=qmt_period:
                       downloader(s, p, date, date),
                       {'kind': 'download', 'symbol': symbol,
                        'qmt_period': qmt_period})
    for period, qmt_period, adjustment, qmt_adjustment in missing_routes:
        label = period + '_' + adjustment
        try:
            data = invoke(lambda: C.get_market_data_ex(
                [], list(symbols), period=qmt_period, start_time=date,
                end_time=date, count=-1, dividend_type=qmt_adjustment,
                fill_data=False, subscribe=False),
                {'kind': 'read_batch', 'route': label, 'symbols': len(symbols)})
        except QmtCallFailed:
            data = {}
            if progress:
                progress({'event': 'BATCH_FALLBACK', 'route': label,
                          'symbols': len(symbols)})
            groups = ([symbols] if len(symbols) <= 20 else
                      [symbols[index:index + 20]
                       for index in range(0, len(symbols), 20)])
            for group in groups:
                try:
                    if len(group) == len(symbols):
                        raise QmtCallFailed('batch already exhausted')
                    value = invoke(lambda selected=list(group): C.get_market_data_ex(
                        [], selected, period=qmt_period, start_time=date,
                        end_time=date, count=-1, dividend_type=qmt_adjustment,
                        fill_data=False, subscribe=False),
                        {'kind': 'read_group_fallback', 'route': label,
                         'symbols': len(group)})
                    if isinstance(value, dict):
                        data.update((symbol, value[symbol]) for symbol in group
                                    if symbol in value)
                    continue
                except QmtCallFailed:
                    pass
                for symbol in group:
                    value = invoke(lambda s=symbol: C.get_market_data_ex(
                        [], [s], period=qmt_period, start_time=date,
                        end_time=date, count=-1, dividend_type=qmt_adjustment,
                        fill_data=False, subscribe=False),
                        {'kind': 'read_symbol_fallback', 'route': label,
                         'symbol': symbol})
                    if isinstance(value, dict) and symbol in value:
                        data[symbol] = value[symbol]
        acquired_at = dt.datetime.now(dt.timezone.utc).isoformat()
        export_started = time.monotonic()
        route_records = []
        prepared = []
        for symbol in symbols:
            check()
            exports, schema, empty, missing, rows, first, last = (
                helpers._prepare_batch(data, [symbol]))
            record = dict(symbol=symbol, route=label, rows=rows,
                          schema=schema, empty=empty, missing=missing,
                          first=first, last=last)
            if exports and source_format in shared.FORMATS:
                prepared.append((record, exports[0]))
            elif exports:
                directory = os.path.join(root, symbol)
                if os.path.islink(directory):
                    raise ValueError('unsafe symbol directory')
                os.makedirs(directory, exist_ok=True)
                filename = label + '.csv'
                path = os.path.join(directory, filename)
                temporary = path + '.' + uuid.uuid4().hex + '.partial'
                exports[0].to_csv(temporary, index=False, encoding='utf-8')
                os.replace(temporary, path)
                record.update(file=filename, sha256=flow.digest(path),
                              bytes=os.path.getsize(path))
            route_records.append(record)
            del exports
        del data
        if prepared:
            shared.write_route(root, label, prepared)
        del prepared
        flow.save(os.path.join(root, label + '.json'), {
            'symbols': symbols, 'route': label, 'records': route_records,
            'acquired_at': acquired_at})
        if progress:
            progress({'event': 'EXPORT_COMPLETE', 'kind': 'export', 'route': label,
                      'elapsed_seconds': time.monotonic() - export_started})
        acquisition_times.append(acquired_at)
        for record in route_records:
            records[record['symbol']].append(record)

    # One acquisition timestamp per batch, pinned before reports. Reopening
    # this batch must never assign a new acquisition watermark to old data.
    completion_path = os.path.join(root, 'acquired.json')
    completion = {'timestamp': max(acquisition_times)}
    if not os.path.exists(completion_path):
        flow.save(completion_path, completion)
    elif flow.read(completion_path) != completion:
        raise ValueError('batch completion differs from route acquisition times')
    completed = flow.read(completion_path)['timestamp']
    result = []
    for symbol in symbols:
        directory = os.path.join(root, symbol)
        if os.path.islink(directory):
            raise ValueError('unsafe symbol directory')
        os.makedirs(directory, exist_ok=True)
        report = {'symbol': symbol, 'symbols': [symbol], 'target_date': date,
                  'status': 'PROBE_COMPLETE_REQUIRES_REVIEW',
                  'completed_symbols': [symbol],
                  'routes': sorted(records[symbol], key=lambda r: r['route'])}
        report_path = os.path.join(directory, 'report.json')
        if source_format in shared.FORMATS:
            report.update(source_format=source_format,
                          batch_sha256=flow.canonical(identity))
            if source_format == shared.FORMAT:
                report['collection_completed_at'] = completed
        event = {'stage': 'after_symbol', 'symbol': symbol, 'timestamp': completed}
        event_path = os.path.join(directory, 'events.jsonl')
        if os.path.exists(report_path):
            saved_report = flow.read(report_path)
            # Reports created before the shared completion field retain their
            # original event file and exact report identity.
            expected_report = report
            if (source_format in shared.FORMATS and
                    'collection_completed_at' not in saved_report):
                expected_report = dict(report)
                expected_report.pop('collection_completed_at')
            if saved_report != expected_report:
                raise ValueError('completed batch report changed')
            if 'collection_completed_at' not in saved_report:
                with open(event_path) as stream:
                    if [json.loads(line) for line in stream if line.strip()] != [event]:
                        raise ValueError('batch acquisition timestamp changed')
        else:
            # Shared reports bind the same timestamp directly to acquired.json.
            # Legacy reports retain the original per-symbol event contract.
            if source_format != shared.FORMAT:
                with open(event_path, 'w') as stream:
                    stream.write(json.dumps(event) + '\n')
                    stream.flush()
                    os.fsync(stream.fileno())
            flow.save(report_path, report)
        result.append(report_path)
    return result
