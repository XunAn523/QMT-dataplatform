"""Receive recent source bundles without taking the automatic daily worker lock."""
import argparse
from collections import Counter
from contextlib import nullcontext
from datetime import datetime
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import time
import urllib.parse
import uuid

from historical.hikyuu.ingest.audit_recent_market_continuity import CALENDARS, DELIVERY, PLANS, ZONE, may_start
from historical.hikyuu.ingest.daily_ack_snapshot import SnapshotPublisher
from historical.hikyuu.ingest.daily_http_transport import DailyHTTPTransport
from historical.hikyuu.ingest.daily_market_coordination import checked_writer_lock, validate_layout
from historical.hikyuu.ingest.daily_packed_delivery import PackedInbox, materialize
from historical.hikyuu.ingest.daily_scratch_publication import _save
from historical.hikyuu.ingest.recent_market_calendar import decode as decode_calendar
from historical.hikyuu.ingest.recent_closed_inbox import ClosedInbox
from historical.hikyuu.ingest.recent_closed_process import process as process_closed
from historical.hikyuu.ingest.recent_market_plan import decode as decode_plan
from historical.hikyuu.ingest.recent_market_process import process
from historical.hikyuu.ingest.recent_market_reconcile import PriorityPause
from historical.hikyuu.ingest.recent_market_source_index import inspect as inspect_source
from historical.hikyuu.ingest.recent_write_guard import guard_short, guard_closed
from historical.hikyuu.ingest.run_daily_market_delivery import BASE, CONTROL, auth_and_db
from historical.hikyuu.ingest.run_terminal_minute_worker import atomic_notice


STOP = False


def limited_url(url):
    parts = urllib.parse.urlsplit(url)
    settings = dict(urllib.parse.parse_qsl(parts.query, keep_blank_values=True))
    settings.update(max_threads='2', max_execution_time='60', max_memory_usage='2147483648',
                    max_rows_to_read='50000000')
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, parts.path,
                                    urllib.parse.urlencode(settings), parts.fragment))


class PriorityGate:
    def __init__(self):
        self.state = None
        self.checked = 0.0

    def may_start(self):
        now = datetime.now(ZONE)
        if (15, 20) <= (now.hour, now.minute) < (18, 0):
            return False
        if self.state is None or time.monotonic() - self.checked >= 5:
            result = subprocess.run(['systemctl', 'show', 'hikyuu-market-daily-auto.service',
                                     '-p', 'ActiveState', '--value'], capture_output=True, text=True, timeout=10)
            if result.returncode:
                raise ValueError('Daily service state unavailable')
            self.state, self.checked = result.stdout.strip(), time.monotonic()
        return may_start(now, self.state)


def acknowledged(result, plan_sha):
    return dict(schema='terminal-daily-symbol-result-v1', status=result['status'],
                plan_sha256=plan_sha, bundle_sha256=result['bundle_sha256'],
                code=result['code'], trade_day=result['trade_day'], periods=result['periods'],
                production_writes=result['production_writes'], cache_cleanup_authorized=False,
                source_completeness_verified=False, historical_asof_verified=False)


def publish_failure(directory, digest, result, publisher):
    """Never replace a durable success if snapshot publication failed later."""
    path = Path(directory) / (digest + '.json')
    if path.exists() or path.is_symlink():
        raise RuntimeError('Durable result already exists; restart to rebuild its snapshot')
    atomic_notice(directory, digest, result)
    publisher.add(digest, result)


def load_inputs(plan_sha):
    plan_path = PLANS / ('plan_' + plan_sha + '.json')
    if plan_path.is_symlink() or not plan_path.is_file() or plan_path.stat().st_size > 8 * 1024 * 1024:
        raise ValueError('Recent plan unavailable')
    plan_raw = plan_path.read_bytes()
    calendar_sha = json.loads(plan_raw).get('calendar_sha256', '')
    if not re.fullmatch(r'[0-9a-f]{64}', calendar_sha):
        raise ValueError('Invalid calendar identity')
    calendar_path = CALENDARS / ('calendar_' + calendar_sha + '.json')
    if calendar_path.is_symlink() or not calendar_path.is_file() or calendar_path.stat().st_size > 65536:
        raise ValueError('Calendar unavailable')
    calendar_raw = calendar_path.read_bytes()
    return decode_plan(plan_raw, plan_sha, calendar_raw), decode_calendar(calendar_raw, calendar_sha)


def main():
    global STOP
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-sha256', required=True)
    parser.add_argument('--mode', choices=('preflight', 'execute'), default='preflight')
    parser.add_argument('--exit-after', type=int, default=0,
                        help='Stop a preflight after this many source bundles')
    parser.add_argument('--preflight-symbol', action='append', default=[],
                        help='Restrict preflight processing to an explicit sample')
    parser.add_argument('--idle-timeout', type=int, default=1800,
                        help='Fail a stalled preflight after this many active seconds')
    args = parser.parse_args()
    if os.name != 'posix' or os.geteuid() != 0 or not re.fullmatch(r'[0-9a-f]{64}', args.plan_sha256):
        raise ValueError('Run as root on Linux with a valid plan digest')
    import fcntl
    if not 0 <= args.exit_after <= 100000 or (args.exit_after and args.mode != 'preflight'):
        raise ValueError('Exit-after is reserved for bounded preflight')
    plan, calendar = load_inputs(args.plan_sha256)
    if (not 60 <= args.idle_timeout <= 86400 or
            (args.preflight_symbol and (args.mode != 'preflight'
             or len(args.preflight_symbol) != len(set(args.preflight_symbol))
             or not set(args.preflight_symbol) <= {row['symbol'] for row in plan['securities']}))):
        raise ValueError('Invalid preflight sample or timeout')
    def stop(*_):
        global STOP
        STOP = True
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    gate = PriorityGate()
    waiting = False
    while not STOP and not gate.may_start():
        if not waiting:
            print('RECENT_WORKER_PAUSED_FOR_DAILY', flush=True)
            waiting = True
        time.sleep(5)
    if STOP:
        return
    if waiting:
        print('RECENT_WORKER_RESUMED', flush=True)
    auth, db = auth_and_db()
    transport = DailyHTTPTransport()
    def open_limited(request, timeout):
        request.full_url = limited_url(request.full_url)
        return transport.open(request, min(timeout, 90))
    db.transport = open_limited
    if db.rows('SELECT timezone() AS timezone') != [dict(timezone='Asia/Shanghai')]:
        raise ValueError('Unexpected database timezone')
    identities = validate_layout(db)
    CONTROL.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock_path = CONTROL / 'recent-continuity-worker.lock'
    if CONTROL.is_symlink() or lock_path.is_symlink():
        raise ValueError('Unexpected recent worker lock')
    lock = lock_path.open('a+b')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    root = DELIVERY / 'hikyuu_terminal_recent' / ('run_' + args.plan_sha256)
    control = BASE / 'terminal-recent-continuity' / args.plan_sha256
    if root.is_symlink() or control.is_symlink():
        raise ValueError('Unexpected recent run root')
    control.mkdir(parents=True, exist_ok=True, mode=0o700)
    preflight_root = control / ('preflight-' + uuid.uuid4().hex) if args.mode == 'preflight' else None
    if preflight_root is not None:
        preflight_root.mkdir(mode=0o700)
    days = sorted({d for value in calendar['markets'].values() for d in value['days']
                   if plan['start'] <= d <= plan['end']})
    inboxes, publishers, seen = {}, {}, set()
    scans = {}
    closed_inbox = ClosedInbox(plan, lambda value:print(json.dumps(value), flush=True))
    closed_seen = set()
    allowed_symbols = {row['symbol'] for row in plan['securities']}
    def writer_lock(table):
        if args.mode == 'preflight':
            # Read-only evidence never authorizes a later write; execute
            # repeats the comparison under the shared production locks.
            return nullcontext()
        return checked_writer_lock(db, table, identities, CONTROL / 'daily-writer.lock',
                                   BASE / 'minute-production-writer.lock')
    def short_guard(table,code,day,digest):
        guard_short(CONTROL/'work',BASE/'terminal-recent-continuity',args.plan_sha256,table,code,day,digest)
    def closed_guard(table,code,day,digest):
        guard_closed(CONTROL/'work',BASE/'terminal-recent-continuity',args.plan_sha256,table,code,day,digest)
    counts, last_report, paused = Counter(), time.monotonic(), False
    preflight_totals, preflight_processed = Counter(), 0
    preflight_filter = set(args.preflight_symbol)
    preflight_identities = set()
    last_activity = time.monotonic()
    print(json.dumps(dict(status='RECENT_WORKER_STARTED', mode=args.mode, plan_sha256=args.plan_sha256,
                          days=len(days), securities=len(plan['securities']))), flush=True)
    try:
        while not STOP:
            if not gate.may_start():
                if not paused:
                    print('RECENT_WORKER_PAUSED_FOR_DAILY', flush=True)
                    paused = True
                time.sleep(5)
                last_activity = time.monotonic()
                continue
            if paused:
                print('RECENT_WORKER_RESUMED', flush=True)
                paused = False
            for publisher in publishers.values():
                publisher.flush_if_due()
            found = False
            for day in days:
                if STOP or not gate.may_start(): break
                day_root = root / ('day_' + day.replace('-', ''))
                incoming = day_root / 'hikyuu_terminal_samples'
                if not incoming.exists(): continue
                if day_root.is_symlink() or incoming.is_symlink() or not incoming.is_dir():
                    raise ValueError('Unexpected recent incoming directory')
                view = dict(trade_day=day, securities=plan['securities'])
                if day not in inboxes:
                    inboxes[day] = PackedInbox(view, lambda value: print(json.dumps(value), flush=True))
                ack_dir = day_root / 'hikyuu_terminal_daily_results'
                if day not in publishers:
                    publishers[day] = SnapshotPublisher(ack_dir, args.plan_sha256, day)
                modified = incoming.stat().st_mtime_ns
                previous = scans.get(day)
                if previous and previous[0] == modified and time.monotonic() - previous[1] < 60:
                    continue
                scans[day] = (modified, time.monotonic())
                pending = inboxes[day].pending(incoming, seen)
                if len(pending) > 16:
                    scans.pop(day, None)
                for item in pending[:16]:
                    if STOP or not gate.may_start(): break
                    digest, code = item['bundle_sha256'], item['code']
                    if args.mode == 'preflight' and preflight_filter and code not in preflight_filter:
                        seen.add(item['folder'].name)
                        continue
                    identity = ('day', day, code)
                    if args.mode == 'preflight' and identity in preflight_identities:
                        seen.add(item['folder'].name)
                        preflight_totals['duplicate_source_identity'] += 1
                        continue
                    found = True
                    last_activity = time.monotonic()
                    ack_path = ack_dir / (digest + '.json')
                    if args.mode == 'execute' and ack_path.exists():
                        if ack_path.is_symlink(): raise ValueError('Unexpected result link')
                        seen.add(item['folder'].name)
                        continue
                    try:
                        folder = materialize(item['packed'], incoming,
                                             dict(trade_day=day, securities=[dict(symbol=code)]))
                        source = inspect_source(folder, digest)
                        if (source['code'], source['trade_day']) != (code, day):
                            raise ValueError('Source index identity differs')
                        source_path = control / 'source-index' / day / (code.replace('.', '_') + '.json')
                        if any(path.is_symlink() for path in (source_path, source_path.parent, control / 'source-index')):
                            raise ValueError('Unexpected source index link')
                        source_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                        if source_path.exists():
                            if json.loads(source_path.read_bytes()) != source:
                                raise ValueError('Prior source index differs; review required')
                        else:
                            _save(source_path, source)
                        result = process(db, folder, digest, plan, calendar, control,
                            lock_factory=writer_lock,
                            may_start=gate.may_start, execute=args.mode == 'execute',
                            allowed_symbols=allowed_symbols,write_guard=short_guard)
                        if args.mode == 'execute':
                            ack = acknowledged(result, args.plan_sha256)
                            atomic_notice(ack_dir, digest, ack)
                            publishers[day].add(digest, ack)
                        else:
                            path = preflight_root / (digest + '.json')
                            _save(path, result)
                            for period in result['periods'][:7]:
                                preflight_totals[period['status']] += 1
                                for key in ('missing_rows', 'conflicting_keys', 'duplicate_rows', 'target_only_keys'):
                                    preflight_totals[key] += int(period.get('before', {}).get(key, 0))
                            preflight_processed += 1
                            preflight_identities.add(identity)
                        seven = result['periods'][:7]
                        accepted = 'PERIOD_VERIFIED' if args.mode == 'execute' else 'PREFLIGHT_PASSED'
                        success = ('intraday_and_day_verified' if args.mode == 'execute'
                                   else 'intraday_and_day_preflight_passed')
                        counts[success if all(p['status'] == accepted for p in seven)
                               else 'source_or_target_review'] += 1
                        seen.add(item['folder'].name)
                    except PriorityPause:
                        break
                    except Exception as exc:
                        counts['bundle_error'] += 1
                        seen.add(item['folder'].name)
                        if args.mode == 'execute':
                            ack = dict(schema='terminal-daily-symbol-result-v1',
                                       status='SYMBOL_REQUIRES_REVIEW', plan_sha256=args.plan_sha256,
                                       bundle_sha256=digest, code=code, trade_day=day, periods=[],
                                       error_type=type(exc).__name__, production_writes='UNKNOWN',
                                       cache_cleanup_authorized=False)
                            publish_failure(ack_dir, digest, ack, publishers[day])
                        print(json.dumps(dict(event='RECENT_BUNDLE_REQUIRES_REVIEW', code=code, day=day,
                                              error_type=type(exc).__name__,
                                              production_writes=False if args.mode == 'preflight' else 'UNKNOWN')),
                              flush=True)
                        if args.mode == 'preflight':
                            preflight_totals['bundle_error'] += 1
                            preflight_processed += 1
                            preflight_identities.add(identity)
                    if args.exit_after and preflight_processed >= args.exit_after:
                        STOP = True
                        break
                publishers[day].flush_if_due()
            closed_root = root / 'closed'
            incoming = closed_root / 'hikyuu_terminal_samples'
            if not STOP and gate.may_start() and incoming.exists():
                if closed_root.is_symlink() or incoming.is_symlink() or not incoming.is_dir():
                    raise ValueError('Unexpected closed-period incoming directory')
                ack_dir = closed_root / 'hikyuu_terminal_daily_results'
                if 'closed' not in publishers:
                    publishers['closed'] = SnapshotPublisher(ack_dir, args.plan_sha256, plan['end'])
                modified = incoming.stat().st_mtime_ns
                previous = scans.get('closed')
                scan_closed = not previous or previous[0] != modified or time.monotonic() - previous[1] >= 60
                if scan_closed: scans['closed'] = (modified, time.monotonic())
                pending_closed = closed_inbox.pending(incoming, closed_seen) if scan_closed else []
                if len(pending_closed) > 16:
                    scans.pop('closed', None)
                for item in pending_closed[:16]:
                    if STOP or not gate.may_start(): break
                    digest, code = item['bundle_sha256'], item['code']
                    if args.mode == 'preflight' and preflight_filter and code not in preflight_filter:
                        closed_seen.add(item['packed'].name)
                        continue
                    identity = ('closed', plan['end'], code)
                    if args.mode == 'preflight' and identity in preflight_identities:
                        closed_seen.add(item['packed'].name)
                        preflight_totals['duplicate_source_identity'] += 1
                        continue
                    found = True
                    last_activity = time.monotonic()
                    ack_path = ack_dir / (digest + '.json')
                    if args.mode == 'execute' and ack_path.exists():
                        if ack_path.is_symlink(): raise ValueError('Unexpected closed result link')
                        closed_seen.add(item['packed'].name)
                        continue
                    try:
                        result = process_closed(db, item['packed'], digest, plan, calendar, control,
                            lock_factory=writer_lock,
                            may_start=gate.may_start, execute=args.mode == 'execute',write_guard=closed_guard)
                        if args.mode == 'execute':
                            ack = dict(schema='terminal-daily-symbol-result-v1',
                                       status='SYMBOL_PARTIAL_REQUIRES_REVIEW', plan_sha256=args.plan_sha256,
                                       bundle_sha256=digest, code=code, trade_day=plan['end'],
                                       periods=result['periods'], production_writes=result['production_writes'],
                                       historical_asof_verified=False, cache_cleanup_authorized=False)
                            atomic_notice(ack_dir, digest, ack)
                            publishers['closed'].add(digest, ack)
                        else:
                            path = preflight_root / (digest + '.json')
                            _save(path, result)
                            for period in result['periods']:
                                preflight_totals['closed_' + period['status']] += 1
                            preflight_processed += 1
                            preflight_identities.add(identity)
                        accepted = {'PERIOD_VERIFIED', 'EXISTING_PERIOD_PRESERVED_UNVERIFIED'}
                        if args.mode == 'preflight': accepted.add('PREFLIGHT_PASSED')
                        counts['closed_periods_processed' if all(p['status'] in accepted for p in result['periods'])
                               else 'closed_source_or_target_review'] += 1
                        closed_seen.add(item['packed'].name)
                    except PriorityPause:
                        break
                    except Exception as exc:
                        counts['closed_bundle_error'] += 1
                        closed_seen.add(item['packed'].name)
                        if args.mode == 'execute':
                            ack = dict(schema='terminal-daily-symbol-result-v1', status='SYMBOL_REQUIRES_REVIEW',
                                       plan_sha256=args.plan_sha256, bundle_sha256=digest, code=code,
                                       trade_day=plan['end'], periods=[], production_writes='UNKNOWN',
                                       cache_cleanup_authorized=False, error_type=type(exc).__name__)
                            publish_failure(ack_dir, digest, ack, publishers['closed'])
                        print(json.dumps(dict(event='RECENT_CLOSED_REQUIRES_REVIEW', code=code,
                                              error_type=type(exc).__name__,
                                              production_writes=False if args.mode == 'preflight' else 'UNKNOWN')),
                              flush=True)
                        if args.mode == 'preflight':
                            preflight_totals['closed_bundle_error'] += 1
                            preflight_processed += 1
                            preflight_identities.add(identity)
                    if args.exit_after and preflight_processed >= args.exit_after:
                        STOP = True
                        break
                publishers['closed'].flush_if_due()
            if time.monotonic() - last_report >= 30:
                print(json.dumps(dict(event='RECENT_WORKER_PROGRESS', counts=dict(counts),
                                      historical_long_periods='PENDING_SEPARATE_RECONCILIATION',
                                      source_completeness_verified=False)), flush=True)
                counts, last_report = Counter(), time.monotonic()
            if not found:
                done = root / 'source-finished.json'
                if args.mode == 'preflight' and time.monotonic() - last_activity >= args.idle_timeout:
                    raise TimeoutError('Recent preflight stalled; inspect source and receiver progress')
                if args.mode == 'execute' and done.exists():
                    if done.is_symlink() or not done.is_file() or done.stat().st_size > 4096:
                        raise ValueError('Unexpected recent source completion marker')
                    expected = dict(schema='recent-source-finished-v1', plan_sha256=args.plan_sha256,
                                    start=plan['start'], end=plan['end'], symbol_day_tasks=plan['symbol_day_tasks'],
                                    closed_symbols=len(plan['securities']), closed_periods_processed=True,
                                    source_completeness_verified=False)
                    if json.loads(done.read_bytes()) != expected:
                        raise ValueError('Recent source completion marker differs')
                    print(json.dumps(dict(status='RECENT_SOURCE_FINISHED_REVIEW_REMAINS_POSSIBLE',
                                          source_completeness_verified=False, historical_asof_verified=False)), flush=True)
                    break
                time.sleep(1)
    finally:
        for publisher in publishers.values(): publisher.flush()
        transport.close()
        fcntl.flock(lock, fcntl.LOCK_UN)
        lock.close()
        if args.mode == 'preflight':
            status = ('RECENT_PREFLIGHT_FINISHED' if args.exit_after and preflight_processed == args.exit_after
                      else 'RECENT_PREFLIGHT_INCOMPLETE')
            print(json.dumps(dict(status=status, processed=preflight_processed,
                                  expected=args.exit_after or None, counts=dict(preflight_totals),
                                  report_directory=str(preflight_root), production_writes=False,
                                  historical_asof_verified=False)), flush=True)


if __name__ == '__main__':
    main()
