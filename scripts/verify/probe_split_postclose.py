"""Bounded serial post-close wire probe; never a live-market or G00 PASS."""
import argparse
from datetime import datetime, time as wall_time, timezone, timedelta
import hashlib
import json
from pathlib import Path
from urllib.parse import urlsplit

from scripts.verify.probe_split_originals import ROUTES, validate

ALL_ROUTES = ROUTES + ('/ws/l2-book', '/ws/bars')
TZ = timezone(timedelta(hours=8))


def validate_postclose(route, ack, event):
    if route in ROUTES:
        return validate(route, ack, event)
    if ack.get('event_type') != 'control.subscribed' or ack.get('contract_revision') != 'split-realtime.v1':
        raise ValueError('split ACK contract')
    if event.get('event_type') != 'unavailable' or event.get('reason') != 'SESSION_CLOSED':
        raise ValueError('derived stream must explicitly close after 15:00:03')
    return 'SESSION_CLOSED_AS_EXPECTED'


def probe(*, base_url='ws://192.168.251.1:26001', connector=None, clock=None, frame_sink=None):
    now = (clock or (lambda: datetime.now(TZ)))().astimezone(TZ)
    if now.time() <= wall_time(15, 0, 3):
        raise ValueError('postclose probe cannot replace the trading-day observer')
    parsed = urlsplit(base_url)
    if (parsed.scheme != 'ws' or parsed.hostname not in {'192.168.251.1', '127.0.0.1'}
            or parsed.port != 26001 or parsed.username or parsed.password or parsed.query or parsed.fragment
            or parsed.path not in ('', '/')):
        raise ValueError('approved readonly endpoint required')
    if connector is None:
        from websockets.sync.client import connect
        connector = connect
    results, passed = {}, True
    for route in ALL_ROUTES:
        try:
            with connector(base_url.rstrip('/') + route + '?symbols=600900.SH', proxy=None,
                    open_timeout=3, close_timeout=.2, max_size=2*1024**2, max_queue=4, ping_interval=None) as ws:
                frames, hashes = [], []
                for _ in range(2):
                    wire = ws.recv(timeout=2)
                    if not isinstance(wire, str) or len(wire.encode()) > 2*1024**2:
                        raise ValueError('bounded text frame required')
                    if frame_sink is not None:
                        frame_sink(route, wire)
                    hashes.append(hashlib.sha256(wire.encode()).hexdigest())
                    frames.append(json.loads(wire))
                status = validate_postclose(route, *frames)
                results[route] = dict(status=status, event_type=frames[1].get('event_type'), wire_sha256=hashes,
                    live_market_verified=False)
        except Exception as error:
            results[route] = dict(status='FAIL', error_type=type(error).__name__)
            passed = False
            break
    return dict(passed=passed, stage='POSTCLOSE_CONTRACT_ONLY', observed_at=now.isoformat(), routes=results,
        max_simultaneous_connections=1, market_correctness='UNVERIFIED', g00_unlocked=False,
        note='Raw latest may be cached or unavailable; ACK/heartbeat never prove live business recovery.')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base-url', default='ws://192.168.251.1:26001')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args(argv)
    result = probe(base_url=args.base_url)
    if args.output:
        with args.output.open('x', encoding='utf8') as handle:
            json.dump(result, handle, ensure_ascii=False, indent=2)
    print(json.dumps(result))
    return 0 if result['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
