#coding:gbk
"""Day collection orchestration. Not yet exposed as a production strategy.

Caller owns the exclusive VIP collector lock and supplies a fail-closed
permission/resource check. The existing stream sender must not run against
these new sources until day-level delivery integration is enabled.
"""
import os
import time

from . import backfill_flow_state as flow
from . import backfill_day_state as day_state
from .backfill_day_batch import acquire_batch
from .backfill_retry import QmtCallFailed, notice
from .holdings_backfill_collector import verify_checkpoint

BATCH_SYMBOLS = 40
SUPPORTED_BATCH_SYMBOLS = (10, 20, BATCH_SYMBOLS)


def _native_status(report, plan):
    routes = report.get('routes', [])
    expected = {period + '_' + adjustment for period in flow.plan_periods(plan)
                for adjustment in ('none', 'qfq', 'hfq')}
    if (report.get('status') != 'PROBE_COMPLETE_REQUIRES_REVIEW' or
            {row.get('route') for row in routes} != expected or
            len(routes) != len(expected)):
        raise ValueError('incomplete native day source report')
    return 'COLLECTED_EMPTY' if all(row.get('rows') == 0 for row in routes) else 'COLLECTED'


def collect_day(C, root, plan, date, helpers, inspector, downloader, check,
                admit=None, progress=None, source_format=None,
                completed_dates=None):
    check()
    admission = day_state.reserve_day(root, plan, date, completed_dates)
    if admission['status'] == 'PAUSED':
        return admission
    started_path = os.path.join(root, 'day_started', date + '.json')
    if os.path.exists(started_path):
        started = flow.read(started_path)
        batch_symbols = started.get('batch_symbols', 10)
        source_format = started.get('source_format')
    else:
        batch_symbols = BATCH_SYMBOLS
        started = {'date': date, 'started_epoch': time.time(),
                   'batch_symbols': batch_symbols}
        if source_format is not None:
            from .backfill_shared_source import FORMATS
            if source_format not in FORMATS:
                raise ValueError('unsupported day source format')
            started['source_format'] = source_format
        day_state._immutable(started_path, started)
    if (started.get('date') != date or
            type(batch_symbols) is not int or batch_symbols not in SUPPORTED_BATCH_SYMBOLS):
        raise ValueError('invalid day batch size checkpoint')
    tasks = day_state._tasks(root, plan, date)
    active_started = time.monotonic()
    stage_seconds = {'acquire_batch': 0.0, 'checkpoint_publish': 0.0,
                     'checkpoint_verify': 0.0}
    total_chunks = (len(tasks) + batch_symbols - 1) // batch_symbols
    if progress:
        progress({'event': 'DAY_COLLECTION_START', 'date': date,
                  'total_tasks': len(tasks), 'total_chunks': total_chunks})
    selections = os.path.join(root, 'day_batches', date)
    failed = []
    members = []
    # Fixed chunks are based on the plan, not on the changing pending queue.
    for index in range(0, len(tasks), batch_symbols):
        shared_cache = {}
        verified = set()
        record_cache = {}
        check()
        reason = admit() if admit else None
        if reason:
            return {'status': 'PAUSED', 'reason': reason, 'date': date,
                    'next_chunk': index // batch_symbols}
        chunk = tasks[index:index + batch_symbols]
        marker = os.path.join(selections, '%05d.json' % (index // batch_symbols))
        if os.path.exists(marker):
            selection = flow.read(marker)
            if (selection.get('plan_sha256') != flow.canonical(plan) or
                    selection.get('chunk') != chunk or
                    any(task not in chunk for task in selection['collect'])):
                raise ValueError('day batch selection changed')
        else:
            selected = []
            for task in chunk:
                path = os.path.join(root, 'tasks', flow.key(task) + '.json')
                if os.path.exists(path):
                    record = flow.read(path)
                    if (record.get('date'), record.get('symbol')) != (task['date'], task['symbol']):
                        raise ValueError('existing task identity changed')
                    if not flow.confirmed(root, plan, task, record):
                        verify_checkpoint(record, shared_cache)
                    verified.add(flow.key(task))
                    record_cache[flow.key(task)] = record
                else:
                    if os.path.exists(os.path.join(root, 'confirmed', flow.key(task) + '.json')):
                        raise ValueError('ACK without task checkpoint')
                    selected.append(task)
            selection = {'plan_sha256': flow.canonical(plan),
                         'chunk': chunk, 'collect': selected}
            day_state._immutable(marker, selection)
        selected = selection['collect']
        # A crash during task-marker publication resumes the identical batch.
        if selected and not all(os.path.exists(os.path.join(
                root, 'tasks', flow.key(task) + '.json')) for task in selected):
            # Preserve fixed batch resume unless a prior QMT failure selected
            # independent members. Those members can be ACKed while others retry.
            split_path = os.path.join(
                selections, '%05d.split.json' % (index // batch_symbols))
            pairs = []
            if not os.path.exists(split_path):
                try:
                    stage_started = time.monotonic()
                    reports = acquire_batch(C, plan, selected, os.path.join(root, 'source'),
                                            helpers, inspector, downloader, check,
                                            max_symbols=batch_symbols,
                                            progress=progress,
                                            **({'source_format': source_format} if source_format else {}))
                    stage_seconds['acquire_batch'] += time.monotonic() - stage_started
                    pairs = list(zip(selected, reports))
                except QmtCallFailed:
                    stage_seconds['acquire_batch'] += time.monotonic() - stage_started
                    day_state._immutable(split_path, selection)
            if os.path.exists(split_path):
                if flow.read(split_path) != selection:
                    raise ValueError('day split selection changed')
                for task in selected:
                    if os.path.exists(os.path.join(root, 'tasks', flow.key(task) + '.json')):
                        continue
                    try:
                        stage_started = time.monotonic()
                        reports = acquire_batch(C, plan, [task], os.path.join(root, 'source'),
                                                helpers, inspector, downloader, check,
                                                progress=progress)
                        stage_seconds['acquire_batch'] += time.monotonic() - stage_started
                        pairs.append((task, reports[0]))
                    except QmtCallFailed as exc:
                        stage_seconds['acquire_batch'] += time.monotonic() - stage_started
                        failed.append(task)
                        notice('QMT_MEMBER_RETRY', exc, date=date, symbol=task['symbol'])
            stage_started = time.monotonic()
            for task, report_path in pairs:
                report = flow.read(report_path)
                record = dict(task, status=_native_status(report, plan),
                              report_path=report_path,
                              report_sha256=flow.digest(report_path))
                day_state._immutable(os.path.join(root, 'tasks', flow.key(task) + '.json'), record)
                verified.add(flow.key(task))
                record_cache[flow.key(task)] = record
            stage_seconds['checkpoint_publish'] += time.monotonic() - stage_started
        stage_started = time.monotonic()
        for task in chunk:
            task_path = os.path.join(root, 'tasks', flow.key(task) + '.json')
            if not os.path.exists(task_path):
                continue
            name = flow.key(task)
            record = record_cache.get(name)
            if record is None:
                record = flow.read(task_path)
            if (record.get('date'), record.get('symbol')) != (task['date'], task['symbol']):
                raise ValueError('day checkpoint identity changed')
            if name not in verified and not flow.confirmed(root, plan, task, record):
                verify_checkpoint(record, shared_cache)
            members.append(dict(task, report_sha256=record['report_sha256']))
        stage_seconds['checkpoint_verify'] += time.monotonic() - stage_started
        if progress:
            progress({'event': 'DAY_CHUNK_COMPLETE', 'date': date,
                      'chunk': index // batch_symbols + 1, 'total_chunks': total_chunks,
                      'completed_tasks': min(index + batch_symbols, len(tasks)) - len(failed),
                      'total_tasks': len(tasks)})
    # COLLECTED means exported, not validated for import, ACKed or cleanable.
    result = {'contract': 'backfill_day_collected_v1', 'status': 'DAY_COLLECTED',
              'date': date, 'plan_sha256': flow.canonical(plan), 'members': members}
    collected_path = os.path.join(root, 'day_collected', date + '.json')
    existing = flow.read(collected_path) if os.path.exists(collected_path) else None
    if failed or (existing and existing.get('contract') == 'backfill_day_collected_v2'):
        result.update(contract='backfill_day_collected_v2',
                      status='DAY_COLLECTION_PARTIAL' if failed else 'DAY_COLLECTED')
        if existing:
            current = {flow.key(member): member for member in members}
            if any(current.get(flow.key(member)) != member for member in existing['members']):
                raise ValueError('partial day source identity changed')
        flow.save(collected_path, result)
    else:
        day_state._immutable(collected_path, result)
    retry_path = os.path.join(root, 'collection_retries', date + '.json')
    previous_retry = flow.read(retry_path) if os.path.exists(retry_path) else {}
    attempt = previous_retry.get('attempt', 0) + 1 if failed else 0
    flow.save(retry_path, {'date': date, 'pending': failed,
                          'attempt': attempt,
                          'next_retry_epoch': time.time() + min(900, 60 * 2 ** min(attempt - 1, 4))
                          if failed else 0})
    if failed:
        return result
    metrics_path = os.path.join(root, 'day_metrics', date + '.json')
    if not os.path.exists(metrics_path):
        ended = time.time()
        active_seconds = time.monotonic() - active_started
        measured = sum(stage_seconds.values())
        day_state._immutable(metrics_path, {'date': date,
            'started_epoch': started['started_epoch'], 'collected_epoch': ended,
            'collection_wall_seconds': ended - started['started_epoch'],
            'active_collection_seconds': active_seconds,
            'collector_stage_seconds': dict(stage_seconds,
                other=max(0.0, active_seconds - measured)),
            'members': len(members)})
    if progress:
        progress({'event': 'DAY_COLLECTION_COMPLETE', 'date': date,
                  'completed_tasks': len(tasks), 'total_tasks': len(tasks),
                  'total_chunks': total_chunks,
                  'active_collection_seconds': time.monotonic() - active_started,
                  'collector_stage_seconds': stage_seconds})
    return result
