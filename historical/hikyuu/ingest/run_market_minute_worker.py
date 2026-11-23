"""Receive the pinned quarterly market backfill through isolated batch queues."""
import argparse
import hashlib
import json
import re
import signal
import time
from pathlib import Path

from historical.hikyuu.ingest.market_minute_contract import load_quarter_plan, market_batches
from historical.hikyuu.ingest.run_terminal_minute_worker import (
    BASE, atomic_notice, auth_and_db, load_cache_bundle, load_chunk, process_cache, process_one,
)

DELIVERY = Path('/data/projects/test_home/deliveries/historical/hikyuu_terminal_samples')
PLANS = DELIVERY.parent / 'hikyuu_market_minute_plans'
FIRST_SHA = '0b98c078bd3b558338626addddadfbb3bc54a1525970eb7f234d349c916ef1ec'
STOP = False


def validate_chunk(folder, sha, universe, windows, floors):
    bundle, manifest, rows = load_chunk(folder, sha)
    code, start, end = bundle['code'], bundle['start'], bundle['end']
    if bundle['schema'] != 'hikyuu-terminal-minute-quarter-v1' or code not in universe:
        raise ValueError('Chunk outside market batch')
    if {'start': start, 'end': end} not in windows:
        raise ValueError('Chunk outside pinned quarters')
    floor = floors.get(code)
    if floor and end < floor:
        raise ValueError('Chunk precedes Beijing listing')
    if manifest.get('effective_start') != (max(start, floor) if floor else start):
        raise ValueError('Chunk listing boundary differs from plan')
    if manifest['candidate']['encoding_loss_rows']:
        raise ValueError('Source values cannot be encoded losslessly')
    return bundle, rows


def validate_done(path, sha, index, symbols, window_count=9):
    if not path.exists():
        return False
    if path.is_symlink() or path.stat().st_size > 65536:
        raise ValueError('Invalid completion marker')
    done = json.loads(path.read_text(encoding='utf-8'))
    counts = done.get('counts', {})
    symbol_hash = hashlib.sha256('\n'.join(symbols).encode()).hexdigest()
    if (done.get('schema') != 'terminal-market-quarter-batch-done-v1'
            or done.get('plan_sha256') != sha or done.get('batch_index') != index
            or done.get('symbols_sha256') != symbol_hash
            or set(counts) != {'ACK_VERIFIED', 'EMPTY_UNRESOLVED', 'REVIEW_REQUIRED', 'PRE_LISTING_EXCLUDED'}
            or any(type(v) is not int or v < 0 for v in counts.values())
            or window_count not in (8, 9)
            or done.get('total_tasks') != len(symbols) * window_count
            or sum(counts.values()) != len(symbols) * window_count):
        raise ValueError('Completion marker does not match pinned batch')
    return True


def settled_completed_batch(batch, sha, index, symbols, windows):
    """Skip bulk revalidation only if every delivery already has a bound outcome."""
    from historical.hikyuu.ingest.terminal_minute_ack import validate_ack
    from historical.hikyuu.ingest.terminal_cache_ack import validate_ack as validate_cache_ack
    batch = Path(batch)
    if not validate_done(batch / 'market_done.json', sha, index, symbols, len(windows)):
        return False
    def read_small(path, limit=65536):
        if path.is_symlink() or not path.is_file() or path.stat().st_size > limit:
            raise ValueError('Invalid retained evidence')
        return path.read_bytes()
    try:
        if batch.is_symlink(): return False
        incoming = batch / 'hikyuu_terminal_samples'
        if incoming.is_symlink(): return False
        if any((batch / name).is_symlink() for name in
               ('hikyuu_terminal_acks', 'hikyuu_terminal_cache_acks', 'hikyuu_terminal_notices')):
            return False
        marker = json.loads(read_small(batch / 'market_done.json'))
        verified = 0
        for folder in incoming.glob('sample_*') if incoming.is_dir() else ():
            if folder.is_symlink() or not folder.is_dir() or not re.fullmatch(r'sample_[0-9a-f]{24}', folder.name):
                return False
            raw = read_small(folder / 'bundle.json')
            digest = hashlib.sha256(raw).hexdigest()
            if folder.name != 'sample_' + digest[:24]: return False
            bundle = json.loads(raw)
            if bundle.get('code') not in symbols or bundle.get('database_written') is not False: return False
            schema = bundle.get('schema')
            if schema == 'hikyuu-terminal-minute-quarter-v1':
                if {'start':bundle.get('start'), 'end':bundle.get('end')} not in windows: return False
                manifest = read_small(folder / 'chunk-manifest.json')
                info = bundle.get('files', {}).get('chunk-manifest.json', {})
                if info.get('bytes') != len(manifest) or info.get('sha256') != hashlib.sha256(manifest).hexdigest(): return False
                data = json.loads(manifest)
                if any(data.get(k) != bundle.get(k) for k in ('code','start','end')): return False
                target = batch / 'hikyuu_terminal_acks' / (digest + '.json')
            elif schema == 'hikyuu-terminal-minute-cache-snapshot-v1' and bundle.get('cache_deleted') is False:
                target = batch / 'hikyuu_terminal_cache_acks' / (digest + '.json')
            else:
                return False
            notice = batch / 'hikyuu_terminal_notices' / (digest + '.json')
            if target.exists() and not notice.exists():
                receipt = json.loads(read_small(target))
                if schema == 'hikyuu-terminal-minute-quarter-v1':
                    validate_ack(receipt, digest, bundle['code'], bundle['start'], bundle['end'], data['source_rows'])
                    verified += 1
                else:
                    validate_cache_ack(receipt, digest, bundle['code'])
            elif notice.exists() and not target.exists():
                record = json.loads(read_small(notice))
                if record.get('bundle_sha256') != digest or record.get('status') not in (
                        'CHUNK_REQUIRES_REVIEW', 'EMPTY_SOURCE_UNRESOLVED', 'CACHE_COVERAGE_UNRESOLVED'):
                    return False
                if record.get('code') is not None and record['code'] != bundle['code']: return False
            else:
                return False
        return verified == marker['counts']['ACK_VERIFIED']
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return False


def main():
    import fcntl
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-sha256', required=True)
    args = parser.parse_args()
    sha = args.plan_sha256
    if not re.fullmatch(r'[0-9a-f]{64}', sha):
        raise ValueError('Invalid plan hash')
    plan = load_quarter_plan((PLANS / ('quarter_plan_' + sha + '.json')).read_bytes(), sha)
    batches, held, floors = market_batches(plan)
    first = json.loads((BASE / 'terminal-minute-first/600519_SH_20240306/completed.json').read_text())
    if first.get('bundle_sha256') != FIRST_SHA:
        raise ValueError('First production receipt differs')
    if DELIVERY.is_symlink() or not DELIVERY.is_dir():
        raise ValueError('Invalid delivery root')
    run_root = DELIVERY / ('market-run-' + sha)
    control = BASE / 'terminal-market-quarter' / sha
    control.mkdir(parents=True, exist_ok=True)
    auth, db = auth_and_db()
    def stop(*_):
        global STOP
        STOP = True
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    with (control / 'worker.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        print(json.dumps(dict(status='MARKET_WORKER_STARTED', batches=len(batches),
                              held_symbols=held, volume_policy='SOURCE_UNCHANGED')), flush=True)
        for index, symbols in enumerate(batches):
            batch = run_root / ('batch-%04d' % index)
            incoming = batch / 'hikyuu_terminal_samples'
            ack, notices = batch / 'hikyuu_terminal_acks', batch / 'hikyuu_terminal_notices'
            cache_ack = batch / 'hikyuu_terminal_cache_acks'
            seen = set()
            universe = set(symbols)
            if settled_completed_batch(batch, sha, index, symbols, plan['windows']):
                print(json.dumps(dict(status='MARKET_BATCH_RECEIVED', batch=index + 1,
                                      total_batches=len(batches), retained_receipts_verified=True)), flush=True)
                continue
            while not STOP:
                if batch.is_symlink() or incoming.is_symlink() or run_root.is_symlink():
                    raise ValueError('Unexpected symbolic link in delivery path')
                for folder in sorted(incoming.glob('sample_*')) if incoming.is_dir() else ():
                    if STOP:
                        break
                    if folder.name in seen or folder.is_symlink() or not folder.is_dir():
                        continue
                    if not re.fullmatch(r'sample_[0-9a-f]{24}', folder.name):
                        continue
                    digest = None
                    try:
                        meta = folder / 'bundle.json'
                        if meta.is_symlink() or not meta.is_file() or meta.stat().st_size > 65536:
                            continue
                        raw = meta.read_bytes()
                        digest = hashlib.sha256(raw).hexdigest()
                        if folder.name != 'sample_' + digest[:24]:
                            raise ValueError('Bundle folder hash differs')
                        schema = json.loads(raw).get('schema')
                        if schema == 'hikyuu-terminal-minute-quarter-v1':
                            validate_chunk(folder, digest, universe, plan['windows'], floors)
                            result = process_one(db, folder, digest, universe, first, ack_root=ack,
                                                 notices=notices, control_root=control / ('batch-%04d' % index))
                        elif schema == 'hikyuu-terminal-minute-cache-snapshot-v1':
                            snapshot, _ = load_cache_bundle(folder, digest)
                            if snapshot['code'] not in universe:
                                raise ValueError('Cache snapshot outside market batch')
                            anchor = snapshot['bundle_sha256']
                            if not re.fullmatch(r'[0-9a-f]{64}', anchor):
                                raise ValueError('Invalid cache anchor')
                            validate_chunk(incoming / ('sample_' + anchor[:24]), anchor,
                                           universe, plan['windows'], floors)
                            result = process_cache(db, folder, digest, universe, ack_root=ack,
                                                   cache_ack_root=cache_ack, notices=notices, delivery=incoming)
                        else:
                            raise ValueError('Unexpected delivery schema')
                        if result == 'LOCK_BUSY':
                            continue
                        seen.add(folder.name)
                    except Exception as exc:
                        if digest is None:
                            continue
                        message = str(exc)
                        if auth.get('pwd'):
                            message = message.replace(auth['pwd'], '[REDACTED]')
                        notice = dict(status='CHUNK_REQUIRES_REVIEW', bundle_sha256=digest,
                                      error_type=type(exc).__name__, error=message,
                                      production_writes='UNKNOWN', do_not_retry=True)
                        atomic_notice(notices, digest, notice)
                        seen.add(folder.name)
                        print(json.dumps(notice, ensure_ascii=False), flush=True)
                if validate_done(batch / 'market_done.json', sha, index, symbols, len(plan['windows'])):
                    print(json.dumps(dict(status='MARKET_BATCH_RECEIVED', batch=index + 1,
                                          total_batches=len(batches))), flush=True)
                    break
                time.sleep(1)
            if STOP:
                break
        print(json.dumps(dict(status='MARKET_WORKER_STOPPED' if STOP else 'MARKET_WORKER_FINISHED',
                              held_symbols=held), ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
