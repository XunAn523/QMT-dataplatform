"""Deliver recent sources, prioritizing the scheduled daily job and holdings."""
import argparse
from collections import Counter
from contextlib import contextmanager
from datetime import date, datetime
import errno
import hashlib
import json
import os
from pathlib import Path
import posixpath
import re
import socket
import threading
import time

from historical.hikyuu.ingest.collect_terminal_sample import verify_connection
from historical.hikyuu.ingest.daily_ack_snapshot import SnapshotReader
from historical.hikyuu.ingest.daily_capture_pipeline import pipeline
from historical.hikyuu.ingest.daily_market_capture_queue import capture_and_deliver, deliver_staged
from historical.hikyuu.ingest.daily_packed_delivery import deliver_packed
from historical.hikyuu.ingest.daily_transport_retry import retry_transport
from historical.hikyuu.ingest.history_worker_attestation import history_guard, require_active_cooperative
from historical.hikyuu.ingest.inspect_terminal_market_universe import read_remote, write_remote
from historical.hikyuu.ingest.older_backfill_priority import daily_task_busy
from historical.hikyuu.ingest.recent_closed_capture_queue import (
    capture_and_deliver as capture_closed, deliver_staged as deliver_closed,
)
from historical.hikyuu.ingest.recent_closed_source import expected_closed_periods
from historical.hikyuu.ingest.recent_market_calendar import decode as decode_calendar
from historical.hikyuu.ingest.recent_market_plan import decode as decode_plan
from historical.hikyuu.ingest.recent_market_reconcile import LONG_TABLES, PriorityPause, ZONE
from historical.hikyuu.ingest.recent_market_window import ClosedWindow, RecentWindow
from historical.hikyuu.ingest.run_daily_market_capture import HISTORY_SHA
from historical.hikyuu.ingest.run_terminal_market_backfill import ensure_dir
from historical.hikyuu.ingest.terminal_symbol_coordination import symbol_lock


def tasks(plan, calendar, first, last, selected=None):
    first_day, last_day = date.fromisoformat(first), date.fromisoformat(last)
    if not date.fromisoformat(plan['start']) <= first_day <= last_day <= date.fromisoformat(plan['end']):
        raise ValueError('Requested dates outside frozen plan')
    if selected is not None:
        if not selected or len(selected) != len(set(selected)):
            raise ValueError('Invalid selected symbols')
        if not set(selected) <= {row['symbol'] for row in plan['securities']}:
            raise ValueError('Selected symbol outside frozen plan')
    holdings = set(plan['holdings'])
    all_days = sorted({day for market in calendar['markets'].values() for day in market['days']
                       if first <= day <= last})
    for phase in ('holdings', 'remaining'):
        for day in all_days:
            symbols = [row['symbol'] for row in plan['securities']
                       if (row['symbol'] in holdings) == (phase == 'holdings')
                       and day in calendar['markets'][row['symbol'][-2:]]['days']
                       and (selected is None or row['symbol'] in selected)]
            if symbols:
                yield phase, day, symbols


def quiet(now):
    if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
        raise ValueError('A timezone-aware clock is required')
    local = now.astimezone(ZONE)
    return (15, 20) <= (local.hour, local.minute) < (18, 0)


def wait_priority(stop_file):
    announced = False
    while True:
        if stop_file.exists():
            raise RuntimeError('Recent capture STOP requested')
        if not quiet(datetime.now(ZONE)) and not daily_task_busy():
            return
        if not announced:
            print('RECENT_CAPTURE_PAUSED_FOR_DAILY', flush=True)
            announced = True
        time.sleep(10)


class ProgressReporter:
    """Keep durable server receipts while limiting repetitive console output."""
    REVIEWS = frozenset(('ACK_REQUIRES_REVIEW', 'ACK_CLOSED_REQUIRES_REVIEW',
                         'CAPTURE_REQUIRES_REVIEW', 'UPLOAD_REQUIRES_REVIEW'))

    def __init__(self, emit):
        self.emit = emit
        self.counts = Counter()

    def __call__(self, value):
        status = value.get('status')
        if status in self.REVIEWS:
            self.counts[status] += 1
            if self.counts[status] <= 3 or self.counts[status] % 100 == 0:
                self.emit(dict(value, occurrences=self.counts[status]))
        elif status in ('DAILY_PIPELINE_PROGRESS', 'DAILY_SOURCE_DAY_ROLLOVER'):
            self.emit(value)


@contextmanager
def history_snapshot(history, source):
    # Do not hold the completed-history runner lock for an entire multi-day run.
    with history_guard(history, HISTORY_SHA, source) as mode:
        pass
    yield mode


@contextmanager
def shared_symbol(history, source, code, stop_file, *, check_history, paused):
    check_history()
    if paused(): raise PriorityPause('Daily priority window')
    # A completed history runner cannot restart between this check and capture.
    with history_guard(history, HISTORY_SHA, source) as current:
        with symbol_lock(history, code, stop_file=stop_file):
            if current == 'ACTIVE_COOPERATIVE':
                require_active_cooperative(history, HISTORY_SHA, source)
            elif (history / 'STOP').exists():
                raise ValueError('Historical STOP requires review')
            if paused(): raise PriorityPause('Daily priority window')
            yield


def main():
    import msvcrt
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--terminal', type=Path, required=True)
    parser.add_argument('--plan-sha256', required=True)
    parser.add_argument('--start-day')
    parser.add_argument('--end-day')
    parser.add_argument('--symbol', action='append')
    parser.add_argument('--preflight', action='store_true',
                        help='Deliver a bounded symbol sample without waiting for publication ACKs')
    args = parser.parse_args()
    if (os.name != 'nt' or socket.gethostname().casefold() != 'xuanling07'
            or not re.fullmatch(r'[0-9a-f]{64}', args.plan_sha256)):
        raise ValueError('Run on the approved QMT terminal with a valid plan')
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp, _redact
    from xtquant import xtdata
    config = config_from_environment(os.environ)
    if posixpath.basename(config.remote_root) != 'qmt_kline':
        raise ValueError('Unexpected delivery root')
    repo = Path.cwd()
    history = repo / 'artifacts/historical/hikyuu/terminal_market_backfill' / HISTORY_SHA
    source = repo / 'historical/hikyuu/ingest'
    control = repo / 'artifacts/historical/hikyuu/terminal_recent_runs' / args.plan_sha256
    if control.is_symlink(): raise ValueError('Unexpected recent control path')
    control.mkdir(parents=True, exist_ok=True)
    stop_file = control / 'STOP'
    if stop_file.exists(): raise ValueError('Recent STOP requires review')
    parent = posixpath.dirname(config.remote_root)
    run_root = posixpath.join(parent, 'hikyuu_terminal_recent', 'run_' + args.plan_sha256)
    ssh = sftp = None
    connections = []
    local = threading.local()
    connection_guard = threading.Lock()
    def connect():
        nonlocal ssh, sftp
        if sftp is None:
            ssh, sftp = connect_sftp(config)
            sftp.get_channel().settimeout(30)
        return sftp
    def reset():
        nonlocal ssh, sftp
        try:
            if sftp is not None: sftp.close()
        finally:
            if ssh is not None: ssh.close()
            ssh = sftp = None
    def close_uploads():
        with connection_guard:
            clients = connections[:]
            connections.clear()
        for thread_ssh, thread_sftp in clients:
            try: thread_sftp.close()
            finally: thread_ssh.close()
    with (control / 'runner.lock').open('a+b') as lock:
        lock.seek(0, os.SEEK_END)
        if lock.tell() == 0: lock.write(b'0'); lock.flush()
        lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        try:
            with history_snapshot(history, source) as history_mode:
                client = connect()
                raw = read_remote(client, posixpath.join(parent, 'hikyuu_market_recent_plans',
                                  'plan_' + args.plan_sha256 + '.json'), 8 * 1024 * 1024)
                calendar_sha = json.loads(raw).get('calendar_sha256', '')
                if not re.fullmatch(r'[0-9a-f]{64}', calendar_sha): raise ValueError('Invalid calendar digest')
                calendar_raw = read_remote(client, posixpath.join(parent, 'hikyuu_market_recent_calendars',
                                           'calendar_' + calendar_sha + '.json'), 65536)
                plan = decode_plan(raw, args.plan_sha256, calendar_raw)
                calendar = decode_calendar(calendar_raw, calendar_sha)
                work = list(tasks(plan, calendar, args.start_day or plan['start'], args.end_day or plan['end'],
                                  args.symbol))
                if not work: raise ValueError('No selected trading-day tasks')
                if args.preflight and (not args.symbol or len(args.symbol) > 8):
                    raise ValueError('Preflight requires at most eight explicitly selected symbols')
                verify_connection(xtdata, args.terminal.resolve(strict=True))
                print(json.dumps(dict(status='RECENT_CAPTURE_STARTED', days=len(work), history_mode=history_mode,
                                      selected_symbols=args.symbol, volume_policy='SOURCE_UNCHANGED',
                                      production_writes=False, cache_deleted=False)), flush=True)
                reporter = ProgressReporter(lambda value:print(json.dumps(value), flush=True))
                def check_history():
                    if stop_file.exists(): raise RuntimeError('Recent capture STOP requested')
                    # Re-attest each time: the older run may complete while paused.
                    with history_guard(history, HISTORY_SHA, source):
                        pass
                def paused():
                    return stop_file.exists() or quiet(datetime.now(ZONE)) or daily_task_busy()
                @contextmanager
                def shared(code):
                    with shared_symbol(history, source, code, stop_file,
                                       check_history=check_history, paused=paused):
                        yield
                full_range = ((args.start_day or plan['start']) == plan['start']
                              and (args.end_day or plan['end']) == plan['end'])
                if args.preflight:
                    delivered = 0
                    for phase, day, symbols in work:
                        day_root = posixpath.join(run_root, 'day_' + day.replace('-', ''))
                        remote_root = posixpath.join(day_root, 'qmt_kline')
                        for directory in (posixpath.join(parent, 'hikyuu_terminal_recent'), run_root, day_root,
                                          posixpath.join(day_root, 'hikyuu_terminal_samples')):
                            ensure_dir(connect(), directory)
                        for code in symbols:
                            while True:
                                wait_priority(stop_file)
                                try:
                                    item = retry_transport(lambda:capture_and_deliver(
                                        xtdata, code, day, lambda:datetime.now(ZONE), control / 'sources',
                                        lock_factory=shared,
                                        deliver=lambda files:deliver_packed(connect(), remote_root, files)),
                                        reset=reset, check=check_history)
                                    break
                                except PriorityPause:
                                    continue
                            delivered += 1
                            if delivered % 10 == 0:
                                print(json.dumps(dict(status='RECENT_PREFLIGHT_CAPTURE_PROGRESS',
                                                      completed=delivered)), flush=True)
                    if full_range:
                        closed_root = posixpath.join(run_root, 'closed')
                        remote_root = posixpath.join(closed_root, 'qmt_kline')
                        for directory in (closed_root, posixpath.join(closed_root, 'hikyuu_terminal_samples')):
                            ensure_dir(connect(), directory)
                        for code in args.symbol:
                            while True:
                                wait_priority(stop_file)
                                try:
                                    item = retry_transport(lambda:capture_closed(
                                        xtdata, code, plan, calendar, lambda:datetime.now(ZONE),
                                        control / 'closed-sources', lock_factory=shared,
                                        deliver=lambda files:deliver_packed(connect(), remote_root, files)),
                                        reset=reset, check=check_history)
                                    break
                                except PriorityPause:
                                    continue
                            delivered += 1
                    print(json.dumps(dict(status='RECENT_PREFLIGHT_CAPTURE_DELIVERED', bundles=delivered,
                                          production_writes=False, cache_deleted=False,
                                          historical_asof_verified=False)), flush=True)
                    return
                for phase, day, symbols in work:
                    day_root = posixpath.join(run_root, 'day_' + day.replace('-', ''))
                    remote_root = posixpath.join(day_root, 'qmt_kline')
                    for directory in (posixpath.join(parent, 'hikyuu_terminal_recent'), run_root, day_root,
                                      posixpath.join(day_root, 'hikyuu_terminal_samples')):
                        ensure_dir(connect(), directory)
                    reader = SnapshotReader(connect(), posixpath.join(day_root, 'hikyuu_terminal_daily_results'),
                                            args.plan_sha256, day)
                    def refresh():
                        def read():
                            reader.sftp = connect()
                            reader.refresh(force=True)
                        return retry_transport(read, reset=reset, check=check_history)
                    while True:
                        wait_priority(stop_file)
                        try:
                            refresh()
                            break
                        except OSError as exc:
                            if exc.errno != errno.ENOENT: raise
                            print('WAITING_FOR_RECENT_RECEIVER', flush=True)
                            time.sleep(5)
                    def prepare(code):
                        check_history()
                        return capture_and_deliver(xtdata, code, day, lambda:datetime.now(ZONE),
                            control / 'sources', lock_factory=shared, deliver=None, stage_only=True)
                    def upload_once(code):
                        if not hasattr(local, 'sftp'):
                            thread_ssh, thread_sftp = connect_sftp(config)
                            thread_sftp.get_channel().settimeout(30)
                            local.ssh, local.sftp = thread_ssh, thread_sftp
                            with connection_guard: connections.append((thread_ssh, thread_sftp))
                        try:
                            state = deliver_staged(code, day, control / 'sources',
                                lambda files:deliver_packed(local.sftp, remote_root, files))
                            return state, {}
                        except Exception:
                            local.sftp.close(); local.ssh.close()
                            del local.sftp; del local.ssh
                            raise
                    def upload(code):
                        return retry_transport(lambda:upload_once(code), reset=lambda:None, check=check_history)
                    while True:
                        wait_priority(stop_file)
                        # A pause can leave delivered but unacknowledged bundles.
                        # Rebuild the window so their durable ACKs are re-read on replay.
                        window = RecentWindow(args.plan_sha256, day, 16, reader.get, check_history,
                                              reporter, refresh=refresh)
                        print(json.dumps(dict(status='RECENT_PHASE_DAY_STARTED', phase=phase, day=day,
                                              securities=len(symbols))), flush=True)
                        try:
                            result = pipeline(symbols, prepare, upload, window, workers=2,
                                              stopped=paused, emit=reporter)
                        finally:
                            close_uploads()
                        if result['status'] == 'DAILY_CAPTURE_STOPPED':
                            continue
                        counts = result['counts']
                        acks = result['ack_counts'] or {}
                        if (counts.get('delivered', 0) != len(symbols) or result['ack_pending'] != 0
                                or sum(acks.values()) != len(symbols)
                                or counts.get('CAPTURE_REQUIRES_REVIEW', 0)
                                or counts.get('UPLOAD_REQUIRES_REVIEW', 0)):
                            raise ValueError('Recent day incomplete; inspect retained stages and ACKs')
                        print(json.dumps(dict(status='RECENT_PHASE_DAY_PROCESSED', phase=phase, day=day,
                                              securities=len(symbols), ack_counts=acks,
                                              long_periods='PENDING_SEPARATE_RECONCILIATION',
                                              source_completeness_verified=False)), flush=True)
                        break
                print(json.dumps(dict(status='RECENT_SHORT_PERIOD_CAPTURE_FINISHED_LONG_PENDING',
                                      production_writes_by_capture=False, cache_deleted=False)), flush=True)
                if full_range:
                    closed_root = posixpath.join(run_root, 'closed')
                    remote_root = posixpath.join(closed_root, 'qmt_kline')
                    for directory in (closed_root, posixpath.join(closed_root, 'hikyuu_terminal_samples')):
                        ensure_dir(connect(), directory)
                    reader = SnapshotReader(connect(), posixpath.join(closed_root, 'hikyuu_terminal_daily_results'),
                                            args.plan_sha256, plan['end'])
                    def refresh_closed():
                        def read():
                            reader.sftp = connect()
                            reader.refresh(force=True)
                        return retry_transport(read, reset=reset, check=check_history)
                    while True:
                        wait_priority(stop_file)
                        try:
                            refresh_closed()
                            break
                        except OSError as exc:
                            if exc.errno != errno.ENOENT: raise
                            print('WAITING_FOR_CLOSED_PERIOD_RECEIVER', flush=True)
                            time.sleep(5)
                    holdings = set(plan['holdings'])
                    for phase in ('holdings', 'remaining'):
                        symbols = [row['symbol'] for row in plan['securities']
                                   if (row['symbol'] in holdings) == (phase == 'holdings')
                                   and (args.symbol is None or row['symbol'] in args.symbol)]
                        if not symbols: continue
                        def prepare_closed(code):
                            check_history()
                            return capture_closed(xtdata, code, plan, calendar, lambda:datetime.now(ZONE),
                                control / 'closed-sources', lock_factory=shared, deliver=None, stage_only=True)
                        def upload_closed_once(code):
                            if not hasattr(local, 'sftp'):
                                thread_ssh, thread_sftp = connect_sftp(config)
                                thread_sftp.get_channel().settimeout(30)
                                local.ssh, local.sftp = thread_ssh, thread_sftp
                                with connection_guard: connections.append((thread_ssh, thread_sftp))
                            try:
                                state = deliver_closed(code, plan, calendar, control / 'closed-sources',
                                    lambda files:deliver_packed(local.sftp, remote_root, files))
                                return state, {}
                            except Exception:
                                local.sftp.close(); local.ssh.close()
                                del local.sftp; del local.ssh
                                raise
                        def upload_closed(code):
                            return retry_transport(lambda:upload_closed_once(code), reset=lambda:None,
                                                   check=check_history)
                        while True:
                            wait_priority(stop_file)
                            def expected_periods(code):
                                targets = expected_closed_periods(plan, calendar, code, datetime.now(ZONE))
                                return {(table, target['end']) for table, period in LONG_TABLES.items()
                                        for target in targets[period]}
                            window = ClosedWindow(args.plan_sha256, plan['end'], 16, reader.get, check_history,
                                                  reporter, refresh=refresh_closed,
                                                  expected_periods=expected_periods)
                            print(json.dumps(dict(status='RECENT_CLOSED_PHASE_STARTED', phase=phase,
                                                  securities=len(symbols))), flush=True)
                            try:
                                result = pipeline(symbols, prepare_closed, upload_closed, window, workers=2,
                                                  stopped=paused, emit=reporter)
                            finally:
                                close_uploads()
                            if result['status'] == 'DAILY_CAPTURE_STOPPED': continue
                            counts, acks = result['counts'], result['ack_counts'] or {}
                            if (counts.get('delivered', 0) != len(symbols) or result['ack_pending'] != 0
                                    or sum(acks.values()) != len(symbols)
                                    or counts.get('CAPTURE_REQUIRES_REVIEW', 0)
                                    or counts.get('UPLOAD_REQUIRES_REVIEW', 0)):
                                raise ValueError('Closed-period sources incomplete; inspect retained stages')
                            print(json.dumps(dict(status='RECENT_CLOSED_PHASE_PROCESSED', phase=phase,
                                                  securities=len(symbols), ack_counts=acks,
                                                  historical_asof_verified=False)), flush=True)
                            break
                if args.symbol is None and full_range:
                    marker = json.dumps(dict(schema='recent-source-finished-v1', plan_sha256=args.plan_sha256,
                                             start=plan['start'], end=plan['end'],
                                             symbol_day_tasks=plan['symbol_day_tasks'],
                                             closed_symbols=len(plan['securities']), closed_periods_processed=True,
                                             source_completeness_verified=False),
                                        sort_keys=True, separators=(',', ':')).encode()
                    write_remote(connect(), posixpath.join(run_root, 'source-finished.json'), marker)
        except Exception as exc:
            raise SystemExit(_redact(type(exc).__name__ + ': ' + str(exc), config)) from None
        finally:
            reset()
            close_uploads()
            xtdata.disconnect()
            lock.seek(0); msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)


if __name__ == '__main__':
    main()
