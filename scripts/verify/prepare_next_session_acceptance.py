"""Bounded, opt-in, seven-route production consumer smoke; never a load test.

No SDK, SSH, cold query, retry, background schedule, or production mutation.
All wire frames are private evidence; stdout contains aggregate results only.
"""
from __future__ import annotations

import argparse
import base64
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import re
import shutil
import time

from scripts.verify.consumer_realtime_acceptance import _decode_raw, _subscription, _validate_event
from scripts.verify.probe_original_poller_ws import ROUTES as ORIGINAL

ROOT = Path(__file__).resolve().parents[2]
BASE = 'ws://192.168.251.1:26001'
SYMBOL = '601318.SH'  # Present in both L1 and L2 after the approved 2026-10-12 replacement.
ROUTES = (*ORIGINAL, *((f'/ws/{s}', 'control.subscribed') for s in ('raw', 'l2-book', 'bars')))
MAX_FRAME = 2 * 1024**2
MAX_CAPTURE = 64 * 1024**2
MIN_FREE = 1024**3


def stock_symbol(value):
    # This seven-route smoke includes L2; BJ is L1-only in the approved source scope.
    if not re.fullmatch(r'[0-9]{6}\.(SH|SZ)', value):
        raise argparse.ArgumentTypeError('seven-route symbol must be six digits with .SH or .SZ')
    return value


def utc():
    return datetime.now(timezone.utc).isoformat()


def strict_json(data):
    def reject(value):
        raise ValueError('non-finite JSON')
    return json.loads(data, parse_constant=reject)


@contextmanager
def execution_lock():
    # Keep the lock file: removing it can break another process's lock ownership.
    path = ROOT / 'artifacts' / 'acceptance-production-consumer.lock'
    path.parent.mkdir(exist_ok=True)
    with path.open('a+b') as handle:
        handle.seek(0, 2)
        if not handle.tell():
            handle.write(b'0'); handle.flush()
        handle.seek(0)
        if os.name == 'nt':
            import msvcrt
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            handle.seek(0)
            if os.name == 'nt':
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(handle, fcntl.LOCK_UN)


class Capture:
    def __init__(self, handle, *, limit=MAX_CAPTURE):
        self.handle, self.limit, self.used, self.frames = handle, limit, 0, 0
        self.digest = hashlib.sha256()

    def record(self, route, wire, *, received_ns, monotonic_ns):
        raw = wire if isinstance(wire, bytes) else wire.encode('utf-8')
        if len(raw) > MAX_FRAME:
            raise ValueError('frame_limit')
        row = dict(route=route, frame_index=self.frames + 1,
                   recv_at_utc_ns=str(received_ns), recv_monotonic_ns=str(monotonic_ns),
                   wire_type='binary' if isinstance(wire, bytes) else 'text',
                   wire_length_bytes=len(raw), wire_sha256=hashlib.sha256(raw).hexdigest(),
                   frame_b64=base64.b64encode(raw).decode('ascii'))
        line = (json.dumps(row, separators=(',', ':')) + '\n').encode()
        if self.used + len(line) > self.limit:
            raise ValueError('capture_budget')
        self.handle.write(line); self.handle.flush()
        self.used += len(line); self.frames += 1; self.digest.update(line)


def classify(route, expected, event, *, first):
    if not isinstance(event, dict):
        raise ValueError('object_required')
    original = route in dict(ORIGINAL)
    kind = event.get('type' if original else 'event_type')
    if first:
        if kind != expected:
            raise ValueError('first_frame_contract')
        if original and expected.endswith('snapshot'):
            if not isinstance(event.get('data'), dict) or event.get('partial') is not False:
                raise ValueError('snapshot_contract')
        elif original:
            if event.get('history_replay') is not False or type(event.get('server_ts_ns')) is not int:
                raise ValueError('original_ack_contract')
        elif event.get('stream') != route.rsplit('/', 1)[-1]:
            raise ValueError('subscription_stream')
        return kind, 'initial_or_control'
    if kind in ('transport_degraded', 'raw.gap', 'bar.gap', 'control.rejected',
                'control.resync_required', 'control.subscription_ended'):
        raise ValueError('explicit_gap_or_degradation')
    if original:
        if kind in ('heartbeat', 'subscribed'):
            return kind, 'control'
        business = {'/ws/quote': 'quote_snapshot', '/ws/poller/l2/quote': 'l2_snapshot',
                    '/ws/poller/l2/order': 'l2_order_batch',
                    '/ws/poller/l2/transaction': 'l2_transaction_batch'}[route]
        if kind != business:
            raise ValueError('original_message_type')
        if kind.endswith('_batch') and not isinstance(event.get('records'), list):
            raise ValueError('original_batch_records')
        return kind, 'business_candidate'  # Not independent real-market proof.
    stream = route.rsplit('/', 1)[-1]
    if stream == 'raw' and kind not in ('raw.frame', 'control.heartbeat'):
        raise ValueError('raw_message_type')
    _validate_event(stream, event)
    return kind, ('control' if kind.startswith('control.') else
                  'quarantine_evidence' if kind == 'bar.quarantined' else 'business_candidate')


def collect_route(route, expected, capture, *, seconds, global_end, connector=None, clock=time.monotonic, symbol=SYMBOL):
    stock_symbol(symbol)
    if connector is None:
        from websockets.sync.client import connect
        connector = connect
    deadline = min(global_end - 1, clock() + seconds)
    result = dict(route=route, started_at=utc(), connectivity='FAIL', market_data='UNVERIFIED',
                  counts={}, categories={}, stop_reason=None)
    counts, categories = Counter(), Counter()
    first = True
    try:
        if deadline - clock() < 1:
            raise TimeoutError('global_deadline')
        url = BASE + route + (f'?symbols={symbol}' if route in dict(ORIGINAL) else '')
        with connector(url, proxy=None, open_timeout=min(3, deadline-clock()), close_timeout=1,
                       max_size=MAX_FRAME, max_queue=4, ping_interval=None) as ws:
            if route not in dict(ORIGINAL):
                ws.send(json.dumps(_subscription(route.rsplit('/', 1)[-1], [symbol])))
            while (remaining := deadline - clock()) > 0:
                try:
                    wire = ws.recv(timeout=min(5 if first else 1, remaining))
                except TimeoutError:
                    if first:
                        raise
                    continue
                now = time.time_ns()
                if shutil.disk_usage(ROOT).free < MIN_FREE:
                    raise OSError('disk_reserve')
                capture.record(route, wire, received_ns=now, monotonic_ns=time.monotonic_ns())
                if isinstance(wire, bytes):
                    if route != '/ws/raw':
                        raise ValueError('binary_on_non_raw_route')
                    event = _decode_raw(wire)
                    strict_json(wire[9:9 + int.from_bytes(wire[5:9], 'big')])
                else:
                    event = strict_json(wire)
                kind, category = classify(route, expected, event, first=first)
                first = False
                result['connectivity'] = 'PASS'
                counts[kind] += 1; categories[category] += 1
        result['stop_reason'] = 'bounded_window_end'
    except Exception as exc:
        # Never print exception text: handshake/WS errors can contain tokens.
        result.update(connectivity='FAIL', stop_reason='consumer_or_contract_error',
                      error_type=type(exc).__name__)
    result.update(ended_at=utc(), counts=dict(counts), categories=dict(categories))
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true', help='Explicitly connect to the fixed production entry')
    parser.add_argument('--symbol', type=stock_symbol, default=SYMBOL,
                        help='One source-subscribed SH/SZ symbol; membership is not verified by this smoke')
    parser.add_argument('--seconds-per-route', type=int, default=12, choices=range(6, 13), metavar='6..12')
    args = parser.parse_args(argv)
    plan = dict(target=BASE, symbol=args.symbol, routes=[r for r, _ in ROUTES], max_connections=1,
                seconds_per_route=args.seconds_per_route, max_wall_seconds=120, max_capture_bytes=MAX_CAPTURE,
                reconnects=0, cold_requests=0, source_sdk_started=False, release_reference=None,
                release_note='Component releases require separate process verification; no global release is inferred.',
                live_release_verified=False, production_mutations=False)
    if not args.execute:
        print(json.dumps(dict(mode='DRY_RUN_NO_NETWORK', plan=plan))); return 0
    # Outputs are always under the ignored local artifacts tree, never user-supplied paths.
    with execution_lock():
        if shutil.disk_usage(ROOT).free < MIN_FREE + MAX_CAPTURE:
            raise RuntimeError('insufficient local disk reserve')
        out = ROOT / 'artifacts' / ('consumer-preparation-' + time.strftime('%Y%m%dT%H%M%S') + '-' + str(os.getpid()))
        out.mkdir(mode=0o700)
        if os.name == 'nt':
            import subprocess
            sid = subprocess.check_output(['whoami', '/user', '/fo', 'csv', '/nh'], text=True).strip().split(',')[-1].strip('"')
            subprocess.run(['icacls', str(out), '/inheritance:r', '/grant:r', f'*{sid}:(OI)(CI)F',
                            '*S-1-5-18:(OI)(CI)F'], check=True, capture_output=True)
        report = dict(plan=plan, started_at=utc(), pid=os.getpid(), results=[],
                      overall='UNVERIFIED', market_acceptance='UNVERIFIED', coverage_complete=False)
        import subprocess
        report['client'] = dict(script_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                                git_commit=subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT,
                                                                   text=True).strip(),
                                websockets=importlib.metadata.version('websockets'))
        (out / 'started.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
        print(json.dumps(dict(started=True, pid=os.getpid(), evidence=str(out))), flush=True)
        end = time.monotonic() + 120
        with (out / 'capture.jsonl').open('xb') as handle:
            capture = Capture(handle)
            try:
                for route, expected in ROUTES:
                    result = collect_route(route, expected, capture, seconds=args.seconds_per_route, global_end=end,
                                           symbol=args.symbol)
                    report['results'].append(result)
                    print(json.dumps(result), flush=True)
                    if result['connectivity'] != 'PASS':
                        report['overall'] = 'FAIL'; break
                report['coverage_complete'] = len(report['results']) == 7 and report['overall'] != 'FAIL'
            finally:
                report.update(ended_at=utc(), capture_bytes=capture.used, capture_frames=capture.frames,
                              capture_sha256=capture.digest.hexdigest())
                report['connectivity'] = 'PASS' if report['coverage_complete'] else 'FAIL'
                data = (json.dumps(report, indent=2) + '\n').encode()
                (out / 'report.json').write_bytes(data)
                (out / 'report.json.sha256').write_text(hashlib.sha256(data).hexdigest() + '\n', encoding='ascii')
        print(json.dumps(dict(connectivity=report['connectivity'], market_acceptance='UNVERIFIED',
                              evidence=str(out))), flush=True)
        return 1 if report['connectivity'] == 'FAIL' else 2


if __name__ == '__main__':
    raise SystemExit(main())
