"""Poll sealed SFTP chunks; write missing minute keys and publish checked ACKs."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import sys
import time
import uuid

from historical.hikyuu.ingest.terminal_minute_ack import create_ack, validate_ack, write_ack
from historical.hikyuu.ingest.terminal_minute_chunk_bundle import load_chunk
from historical.hikyuu.ingest.terminal_minute_cache_bundle import load_cache_bundle
from historical.hikyuu.ingest.inspect_terminal_cache_target import compare_cache
from historical.hikyuu.ingest.terminal_cache_ack import make_ack as make_cache_ack
from historical.hikyuu.ingest.terminal_cache_ack import write_ack as write_cache_ack
from historical.hikyuu.ingest.terminal_cache_ack import validate_ack as validate_cache_ack
from historical.hikyuu.ingest.publish_terminal_minute_chunk import publish

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json
from test_qmt_isolated import BASE

DELIVERY = Path('/data/projects/test_home/deliveries/historical/hikyuu_terminal_samples')
ACK = DELIVERY.parent / 'hikyuu_terminal_acks'
CACHE_ACK = DELIVERY.parent / 'hikyuu_terminal_cache_acks'
NOTICES = DELIVERY.parent / 'hikyuu_terminal_notices'
STOP = False


def atomic_notice(directory, digest, data):
    directory.mkdir(parents=True, exist_ok=True, mode=0o755)
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError('Unexpected notice directory')
    path = directory / (digest + '.json')
    temp = directory / ('.' + uuid.uuid4().hex + '.partial')
    payload = json.dumps(data, ensure_ascii=False, sort_keys=True, indent=2).encode()
    try:
        with temp.open('xb') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        temp.chmod(0o644)
        try:
            os.link(temp, path)
        except FileExistsError:
            if path.is_symlink() or path.read_bytes() != payload:
                raise ValueError('Existing notice differs')
    finally:
        temp.unlink(missing_ok=True)
    return path


def process_one(db, folder, digest, universe, first, *, ack_root=ACK, notices=NOTICES,
                control_root=BASE / 'terminal-minute-chunks'):
    bundle, manifest, rows = load_chunk(folder, digest)
    if bundle['code'] not in universe:
        return 'OUTSIDE_UNIVERSE'
    ack = ack_root / (digest + '.json')
    notice = notices / (digest + '.json')
    if ack.exists():
        if ack.is_symlink():
            raise ValueError('ACK symlink refused')
        validate_ack(json.loads(ack.read_text()), digest, bundle['code'], bundle['start'], bundle['end'], len(rows))
        return 'ALREADY_ACKED'
    if notice.exists():
        if notice.is_symlink():
            raise ValueError('Notice symlink refused')
        return 'ALREADY_NOTICED'
    if not rows:
        atomic_notice(notices, digest, dict(status='EMPTY_SOURCE_UNRESOLVED', bundle_sha256=digest,
            code=bundle['code'], start=bundle['start'], end=bundle['end'], production_writes=False))
        return 'EMPTY_SOURCE_UNRESOLVED'
    control = control_root / (bundle['code'].replace('.', '_') + '_' + bundle['start'] + '_' + bundle['end'])
    import fcntl
    with (BASE / 'minute-production-writer.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 'LOCK_BUSY'
        result = publish(db, folder, digest, universe, first, control)
        if result['status'] != 'MINUTE_CHUNK_VERIFIED':
            raise ValueError('Unexpected publication result')
        receipt = json.loads((control / 'completed.json').read_text())
        write_ack(ack_root, create_ack(receipt))
    return 'ACK_VERIFIED'


def process_cache(db, folder, digest, universe, *, ack_root=ACK, cache_ack_root=CACHE_ACK,
                  notices=NOTICES, delivery=DELIVERY):
    snapshot, rows = load_cache_bundle(folder, digest)
    code, anchor_hash = snapshot['code'], snapshot['bundle_sha256']
    if not isinstance(anchor_hash, str) or not re.fullmatch(r'[0-9a-f]{64}', anchor_hash):
        raise ValueError('Invalid anchor bundle hash')
    if code not in universe:
        return 'OUTSIDE_UNIVERSE'
    result_path, notice = cache_ack_root / (digest + '.json'), notices / (digest + '.json')
    if result_path.exists():
        if result_path.is_symlink():
            raise ValueError('Cache ACK symlink refused')
        validate_cache_ack(json.loads(result_path.read_text()), digest, code)
        return 'ALREADY_ACKED'
    if notice.exists():
        if notice.is_symlink():
            raise ValueError('Notice symlink refused')
        return 'ALREADY_NOTICED'
    anchor, _, confirmed = load_chunk(delivery / ('sample_' + anchor_hash[:24]), anchor_hash)
    anchor_ack = ack_root / (anchor_hash + '.json')
    if anchor_ack.is_symlink() or not anchor_ack.is_file() or anchor['code'] != code:
        raise ValueError('Anchor chunk ACK missing or mismatched')
    validate_ack(json.loads(anchor_ack.read_text()), anchor_hash, code, anchor['start'], anchor['end'], len(confirmed))
    import fcntl
    with (BASE / 'minute-production-writer.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 'LOCK_BUSY'
        result = compare_cache(db, code, rows)
        if not result['all_match'] or result['encoding_losses']:
            atomic_notice(notices, digest, dict(status='CACHE_COVERAGE_UNRESOLVED',
                bundle_sha256=digest, code=code, missing_rows=len(result['missing']),
                conflicting_rows=len(result['conflicts']), encoding_loss_rows=len(result['encoding_losses']),
                cache_deleted=False, production_writes=False))
            return 'CACHE_COVERAGE_UNRESOLVED'
        write_cache_ack(cache_ack_root, make_cache_ack(digest, snapshot, result))
    return 'CACHE_ACK_VERIFIED'


def completed_run(path, universe_size):
    if not path.exists():
        return False
    if path.is_symlink() or path.stat().st_size > 65536:
        raise ValueError('Invalid batch completion notice')
    notice = json.loads(path.read_text())
    counts = notice.get('counts', {})
    if (notice.get('schema') != 'hikyuu-terminal-run-done-v1'
            or notice.get('status') not in ('RUN_FINISHED_WITH_UNRESOLVED',
                                             'RUN_CAPTURED_CHUNKS_ACKED_COVERAGE_NOT_VERIFIED')
            or set(counts) != {'ACK_VERIFIED', 'EMPTY_UNRESOLVED', 'REVIEW_REQUIRED'}
            or any(type(v) is not int or v < 0 for v in counts.values())
            or notice.get('total_tasks') != universe_size * 51
            or sum(counts.values()) != notice['total_tasks']
            or not re.fullmatch(r'[0-9a-f]{64}', notice.get('plan_sha256', ''))):
        raise ValueError('Invalid batch completion notice')
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--inventory', required=True, type=Path)
    parser.add_argument('--inventory-sha256', required=True)
    parser.add_argument('--poll-seconds', type=int, default=1)
    args = parser.parse_args()
    if not 1 <= args.poll_seconds <= 60:
        raise ValueError('Invalid poll interval')
    payload = args.inventory.resolve(strict=True).read_bytes()
    if hashlib.sha256(payload).hexdigest() != args.inventory_sha256:
        raise ValueError('Holdings inventory hash mismatch')
    inv = json.loads(payload)
    universe = {r['symbol'] for r in inv['symbols']}
    if (inv.get('status') != 'HOLDINGS_MINUTE_INVENTORY_NO_WRITES'
            or len(universe) != len(inv['symbols']) or not universe):
        raise ValueError('Invalid holdings universe')
    first = json.loads((BASE / 'terminal-minute-first/600519_SH_20240306/completed.json').read_text())
    if first.get('bundle_sha256') != '0b98c078bd3b558338626addddadfbb3bc54a1525970eb7f234d349c916ef1ec':
        raise ValueError('Unexpected first-batch receipt')
    if DELIVERY.is_symlink() or DELIVERY.parent.resolve() != DELIVERY.parent:
        raise ValueError('Unexpected delivery path')
    if not DELIVERY.is_dir():
        raise ValueError('Expected existing SFTP delivery directory')
    auth, db = auth_and_db()
    seen, seen_names, handled = set(), set(), 0
    def stop(*_):
        global STOP
        STOP = True
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    print(json.dumps(dict(status='MINUTE_WORKER_STARTED', universe=len(universe), production_writes=False)), flush=True)
    while not STOP:
        for folder in sorted(DELIVERY.glob('sample_*')):
            if STOP:
                break
            if folder.name in seen_names:
                continue
            if folder.is_symlink() or not folder.is_dir() or not re.fullmatch(r'sample_[0-9a-f]{24}', folder.name):
                continue
            digest = None
            try:
                path = folder / 'bundle.json'
                if path.is_symlink() or path.stat().st_size > 65536:
                    continue
                raw = path.read_bytes()
                schema = json.loads(raw).get('schema')
                if schema not in ('hikyuu-terminal-minute-chunk-v1', 'hikyuu-terminal-minute-cache-snapshot-v1'):
                    continue
                digest = hashlib.sha256(raw).hexdigest()
                if folder.name != 'sample_' + digest[:24] or digest in seen:
                    continue
                result = (process_one(db, folder, digest, universe, first)
                          if schema == 'hikyuu-terminal-minute-chunk-v1'
                          else process_cache(db, folder, digest, universe))
                if result == 'LOCK_BUSY':
                    continue
                seen.add(digest)
                seen_names.add(folder.name)
                handled += 1
                if result in ('ACK_VERIFIED', 'EMPTY_SOURCE_UNRESOLVED', 'CACHE_ACK_VERIFIED', 'CACHE_COVERAGE_UNRESOLVED'):
                    print(json.dumps(dict(status=result, bundle_sha256=digest)), flush=True)
            except Exception as exc:
                # Persist uncertain errors for the Windows producer; never auto-retry a write.
                if not isinstance(digest, str) or not re.fullmatch(r'[0-9a-f]{64}', digest):
                    continue
                message = str(exc).replace(auth.get('pwd', ''), '[REDACTED]') if auth.get('pwd') else str(exc)
                notice = dict(status='CHUNK_REQUIRES_REVIEW', bundle_sha256=digest,
                              error_type=type(exc).__name__, error=message,
                              production_writes='UNKNOWN', do_not_retry=True)
                atomic_notice(NOTICES, digest, notice)
                seen.add(digest)
                seen_names.add(folder.name)
                print(json.dumps(notice, ensure_ascii=False), flush=True)
        if completed_run(DELIVERY / 'holdings_20261102_done.json', len(universe)):
            print(json.dumps(dict(status='MINUTE_WORKER_BATCH_FINISHED', handled=handled)), flush=True)
            break
        time.sleep(args.poll_seconds)
    print(json.dumps(dict(status='MINUTE_WORKER_STOPPED', handled=handled)), flush=True)


if __name__ == '__main__':
    main()
