#coding:gbk
"""Paste into VIP QMT for rolling day-batch backfill."""
from __future__ import print_function

import os
import json
import shutil
import sys
import time

REPOSITORY_ROOT = r"D:\projects\pro\data-platform"
STATE_ROOT = os.path.join(REPOSITORY_ROOT, "artifacts", "historical", "qmt_kline",
                          "runtime", "backfill_stream", "star_v1")
COLLECTOR_LOCK = os.path.join(REPOSITORY_ROOT, "artifacts", "historical", "qmt_kline",
                              "runtime", "backfill_stream", "vip_collector.lock")
DAY_LIMIT = 20
MAX_PENDING_DAYS = 10
MAX_SPOOL_BYTES = 20 * 1024**3
MIN_FREE_BYTES = 100 * 1024**3
REQUIRED_RUNTIME = 'stream_runtime_v6'
REQUIRED_DAY_RUNTIME = 'backfill_day_runtime_v4'
_RAN = False


class Paused(RuntimeError):
    pass


def collect(C, downloader, sleep=time.sleep, state_root=None):
    from historical.qmt_kline.collection.backfill_retry import CallWatch, retryable, notice, delay
    with CallWatch() as watch:
        attempts = 0
        while True:
            try:
                return _collect(C, downloader, sleep, state_root, watch)
            except OSError as exc:
                if not retryable(exc):
                    raise
                attempts += 1
                notice('COLLECTION_START_WAIT', exc, attempt=attempts,
                       retry_seconds=delay(attempts))
                sleep(delay(attempts))


def _collect(C, downloader, sleep, state_root, watch):
    from historical.qmt_kline.collection import backfill_flow_state as flow
    from historical.qmt_kline.collection import backfill_day_state as day_state
    from historical.qmt_kline.collection import backfill_day_collector as collector
    from historical.qmt_kline.collection import backfill_retry as retry
    from historical.qmt_kline.collection import daily_incremental_collector as helpers
    from historical.qmt_kline.collection.stream_backfill_collector import observe_calendar
    from historical.qmt_kline.prototypes.backfill import PROTOTYPE_holdings_probe as inspector
    state_root = STATE_ROOT if state_root is None else state_root
    plan = flow.load_plan(os.path.join(state_root, 'plan.json'))
    window = day_state.pin_window(state_root, plan, DAY_LIMIT, MAX_PENDING_DAYS)
    coordination_sampled = [float('-inf')]
    active_source_format = [None]
    resource_sampled = [float('-inf')]
    spool_sampled = [float('-inf')]
    stage_seconds = {}
    stage_calls = {}
    confirmed_dates = set()
    known_dates = set(window['dates'])
    collected_dates = set(
        name[:-5] for name in os.listdir(os.path.join(state_root, 'day_collected'))
        if name.endswith('.json') and name[:-5] in known_dates) if os.path.isdir(
            os.path.join(state_root, 'day_collected')) else set()

    def confirmed(date):
        if date in confirmed_dates:
            return True
        marker = os.path.join(state_root, 'day_confirmed', date + '.json')
        if os.path.exists(marker) and day_state.confirmed_day(state_root, plan, date):
            confirmed_dates.add(date)
            return True
        return False

    def fast_check():
        if os.path.exists(os.path.join(state_root, 'STOP')):
            raise Paused('MANUAL_STOP')
        now = time.monotonic()
        # Short QMT calls previously reopened calendar.json and permit.json
        # thousands of times per day. One-second coordination latency remains
        # much shorter than a synchronous call and DAILY keeps priority.
        if now - coordination_sampled[0] >= 1:
            observe_calendar(C, inspector, state_root)
            try:
                permit = flow.read(os.path.join(state_root, 'permit.json'))
                reason = flow.permit_reason(permit, plan)
                if active_source_format[0] and not reason:
                    if active_source_format[0] not in permit.get('source_formats', []):
                        reason = 'SOURCE_READER_UPGRADE_REQUIRED'
            except (OSError, ValueError, KeyError, TypeError):
                reason = 'COORDINATION_UNAVAILABLE'
            if reason:
                raise Paused(reason)
            coordination_sampled[0] = now
        if now - resource_sampled[0] >= 5:
            values, errors = helpers._windows_resources()
            values.update(errors=errors,
                          disk_free_bytes=shutil.disk_usage(state_root).free,
                          cache_free_bytes=shutil.disk_usage(inspector.CACHE_PATH).free)
            if values['errors']:
                raise Paused('RESOURCE_SAMPLE_UNAVAILABLE')
            for field, threshold, minimum in (
                    ('available_memory_bytes', 'min_available_memory_bytes', True),
                    ('current_working_set_bytes', 'max_current_working_set_bytes', False)):
                actual = values.get(field)
                if actual is None:
                    raise Paused('RESOURCE_SAMPLE_UNAVAILABLE:' + field)
                limit = helpers.STOP_THRESHOLDS[threshold]
                if (minimum and actual < limit) or (not minimum and actual > limit):
                    raise Paused('RESOURCE_LIMIT:' + field)
            if values['disk_free_bytes'] < MIN_FREE_BYTES:
                raise Paused('DISK_LOW')
            if values['cache_free_bytes'] < MIN_FREE_BYTES:
                raise Paused('DISK_LOW')
            resource_sampled[0] = now

    def full_admission():
        try:
            fast_check()
        except Paused as exc:
            return str(exc)
        # Day slots are enforced by day_state. Disable only the obsolete
        # stock-count limit while retaining permit, review, link and spool gates.
        started = time.monotonic()
        reuse_spool = started - spool_sampled[0] < 5
        # Only successful scans can be reused, for at most five seconds.
        # Permit, STOP, disk space and review backlog are still checked each time.
        previous_scan = spool_sampled[0]
        spool_sampled[0] = float('-inf')
        try:
            reason = flow.admission(
                state_root, plan, inspector.CACHE_PATH, max_batches=None,
                max_bytes=MAX_SPOOL_BYTES, min_free_bytes=MIN_FREE_BYTES,
                skip_spool_scan=reuse_spool)
            if reason is None:
                spool_sampled[0] = previous_scan if reuse_spool else started
            return reason
        finally:
            elapsed = time.monotonic() - started
            stage_seconds['admission'] = stage_seconds.get('admission', 0) + elapsed
            stage_calls['admission'] = stage_calls.get('admission', 0) + 1

    status = {'task_id': plan['task_id'], 'runtime': flow.RUNTIME_VERSION,
              'mode': 'DAY_BATCH', 'batch_days': DAY_LIMIT,
              'total_days': len(window['dates']),
              'max_pending_days': MAX_PENDING_DAYS}
    last_console = [None]
    last_call_snapshot = [0.0]

    def publish_status(value):
        value['session_stage_seconds'] = {k: round(v, 3) for k, v in stage_seconds.items()}
        value['session_stage_calls'] = dict(stage_calls)
        value['updated_epoch'] = time.time()
        retry.snapshot(os.path.join(state_root, 'collector_status.json'), value)
        signature = (value.get('status'), value.get('reason'), value.get('date'),
                     value.get('next_chunk'), value.get('completed_days'),
                     value.get('pending_days'))
        if signature != last_console[0]:
            try:
                print('[stream-day-backfill] ' + json.dumps(value, sort_keys=True), flush=True)
            except OSError:
                pass
            last_console[0] = signature

    def report(event):
        watch.observe(event)
        if event.get('event') in ('CALL_COMPLETE', 'EXPORT_COMPLETE'):
            kind = event['kind']
            stage_seconds[kind] = stage_seconds.get(kind, 0) + event['elapsed_seconds']
            stage_calls[kind] = stage_calls.get(kind, 0) + 1
        if event.get('event') in ('CALL_START', 'CALL_COMPLETE', 'EXPORT_COMPLETE'):
            if time.monotonic() - last_call_snapshot[0] < 5:
                return
            last_call_snapshot[0] = time.monotonic()
        value = dict(status)
        value['session_stage_seconds'] = {k: round(v, 3) for k, v in stage_seconds.items()}
        value['session_stage_calls'] = dict(stage_calls)
        value.update(event)
        value['updated_epoch'] = time.time()
        if event.get('event') == 'DAY_CHUNK_COMPLETE':
            value['progress_percent'] = round(
                100.0 * event['completed_tasks'] / event['total_tasks'], 1)
        retry.snapshot(os.path.join(state_root, 'collector_status.json'), value)
        visible = (event.get('event') != 'DAY_CHUNK_COMPLETE' or
                   event.get('chunk') == event.get('total_chunks') or
                   event.get('chunk', 0) % 10 == 0)
        signature = (event.get('event'), event.get('date'), event.get('chunk'),
                     event.get('route'), event.get('attempt'))
        if visible and signature != last_console[0]:
            try:
                print('[stream-day-backfill] ' + json.dumps(value, sort_keys=True), flush=True)
            except OSError:
                pass
            last_console[0] = signature
    while True:
        try:
            fast_check()
            scheduling_started = time.monotonic()
            next_date = None
            pending = []
            for date in window['dates']:
                if confirmed(date):
                    continue
                pending.append(date)
                retry_path = os.path.join(state_root, 'collection_retries', date + '.json')
                pending_collection = None
                if os.path.exists(retry_path):
                    pending_collection = flow.read(retry_path)
                    if (pending_collection.get('pending') and
                            time.time() < pending_collection.get('next_retry_epoch', 0)):
                        continue
                collected_path = os.path.join(state_root, 'day_collected', date + '.json')
                if next_date is None and not os.path.exists(collected_path):
                    next_date = date
                if next_date is None and pending_collection and pending_collection.get('pending'):
                    next_date = date
                if (next_date is None and os.path.exists(collected_path) and flow.read(collected_path).get(
                        'status') == 'DAY_COLLECTION_PARTIAL'):
                    next_date = date
                if next_date is not None:
                    break
            if next_date is None:
                elapsed = time.monotonic() - scheduling_started
                stage_seconds['scheduling'] = stage_seconds.get('scheduling', 0) + elapsed
                stage_calls['scheduling'] = stage_calls.get('scheduling', 0) + 1
                if not pending:
                    status.update(status='DAY_WINDOW_COMPLETE', completed_days=len(window['dates']),
                                  pending_days=0, reason=None)
                    publish_status(status)
                    return status
                status.update(status='DRAINING', reason='WAITING_FOR_DAY_ACKS',
                              completed_days=len(window['dates']) - len(pending),
                              pending_days=len(pending))
                publish_status(status)
                sleep(10)
                continue
            started_path = os.path.join(state_root, 'day_started', next_date + '.json')
            elapsed = time.monotonic() - scheduling_started
            stage_seconds['scheduling'] = stage_seconds.get('scheduling', 0) + elapsed
            stage_calls['scheduling'] = stage_calls.get('scheduling', 0) + 1
            try:
                from historical.qmt_kline.collection import backfill_shared_source as shared
                pinned_format = (flow.read(started_path).get('source_format')
                                 if os.path.exists(started_path)
                                 else shared.configured_format(state_root, plan))
            except (OSError, ValueError, KeyError, TypeError):
                raise Paused('SOURCE_SWITCH_UNAVAILABLE')
            if pinned_format != active_source_format[0]:
                active_source_format[0] = pinned_format
                coordination_sampled[0] = float('-inf')
            result = collector.collect_day(C, state_root, plan, next_date, helpers,
                                           inspector, downloader, fast_check,
                                           admit=full_admission, progress=report,
                                           completed_dates=confirmed_dates,
                                           **({'source_format': pinned_format}
                                              if pinned_format else {}))
            if result['status'] == 'PAUSED':
                status.update(status='PAUSED', reason=result['reason'], date=next_date,
                              next_chunk=result.get('next_chunk'))
                publish_status(status)
                sleep(10)
                continue
            collected_dates.add(next_date)
            collected = len(collected_dates)
            status.update(status='RUNNING', reason=None, last_date=next_date,
                          collected_days=collected)
            publish_status(status)
        except Paused as exc:
            status.update(status='PAUSED', reason=str(exc))
            publish_status(status)
            if str(exc) == 'MANUAL_STOP':
                return status
            sleep(10)
        except Exception as exc:
            if retry.retryable(exc):
                status.update(status='RECOVERY_WAIT', reason=type(exc).__name__)
                publish_status(status)
                retry.notice('COLLECTION_RECOVERY_WAIT', exc, retry_seconds=10)
                sleep(10)
                continue
            status.update(status='STOPPED_ERROR', reason=type(exc).__name__)
            publish_status(status)
            raise


def init(C):
    print('[stream-day-backfill] waiting for after_init')


def after_init(C):
    global _RAN
    if _RAN:
        return
    _RAN = True
    run_after_init(C, STATE_ROOT, download_history_data)


def run_after_init(C, state_root, downloader):
    sys.path.insert(0, REPOSITORY_ROOT)
    from historical.qmt_kline.collection import backfill_flow_state as flow
    if getattr(flow, 'RUNTIME_VERSION', None) != REQUIRED_RUNTIME:
        raise RuntimeError('QMT cached runtime is outdated')
    if getattr(flow, 'DAY_RUNTIME_VERSION', None) != REQUIRED_DAY_RUNTIME:
        raise RuntimeError('QMT cached day runtime is outdated')
    import msvcrt
    os.makedirs(state_root, exist_ok=True)
    with open(COLLECTOR_LOCK, 'a+b') as lock:
        lock.write(b'0')
        lock.flush()
        lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        try:
            collect(C, downloader, state_root=state_root)
        finally:
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
