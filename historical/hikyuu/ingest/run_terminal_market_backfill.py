"""Run the frozen market quarter plan, with per-batch durable completion."""
import argparse
import errno
import hashlib
import json
import os
from pathlib import Path
import posixpath
import socket
import stat
import time
import uuid

from historical.hikyuu.ingest.collect_terminal_sample import verify_connection
from historical.hikyuu.ingest.market_minute_contract import expected_quarters, load_quarter_plan, market_batch_root, market_batches
from historical.hikyuu.ingest.parallel_terminal_backfill import execute_jobs, run_parallel
from historical.hikyuu.ingest.run_terminal_holdings_backfill import remote_read, save, save_state, load_state


def ensure_dir(sftp, path):
    try:
        info = sftp.lstat(path)
    except IOError as exc:
        if exc.errno != errno.ENOENT:
            raise
        try:
            sftp.mkdir(path, mode=0o750)
        except IOError:
            info = sftp.lstat(path)
        else:
            info = sftp.lstat(path)
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError('Unexpected remote directory: ' + path)


def publish_marker(sftp, path, body):
    current = remote_read(sftp, path)
    if current is not None:
        if current != body:
            raise ValueError('Existing batch marker differs')
        return
    temporary = path + '.partial-' + uuid.uuid4().hex
    with sftp.open(temporary, 'wb') as stream:
        stream.write(json.dumps(body, sort_keys=True).encode())
    if remote_read(sftp, temporary) != body:
        raise ValueError('Batch marker transfer differs')
    sftp.rename(temporary, path)
    if remote_read(sftp, path) != body:
        raise ValueError('Batch marker verification failed')


def marker_for(sha, index, symbols, counts, cache_counts=None, window_count=9):
    keys = ('ACK_VERIFIED', 'EMPTY_UNRESOLVED', 'REVIEW_REQUIRED', 'PRE_LISTING_EXCLUDED')
    if any(type(counts.get(k)) is not int or counts[k] < 0 for k in keys):
        raise ValueError('Invalid task counts')
    counts = {key: counts[key] for key in keys}
    if window_count not in (8, 9) or sum(counts.values()) != len(symbols) * window_count:
        raise ValueError('Not all quarter tasks are accounted for')
    cache_keys = ('CLEANED', 'NO_FILE', 'DEFERRED', 'COVERED_BY_GROUP')
    cache_counts = {key: (cache_counts or {}).get(key, 0) for key in cache_keys}
    if any(type(value) is not int or value < 0 for value in cache_counts.values()):
        raise ValueError('Invalid cache counts')
    return dict(schema='terminal-market-quarter-batch-done-v1', plan_sha256=sha, batch_index=index,
                symbols_sha256=hashlib.sha256('\n'.join(symbols).encode()).hexdigest(),
                total_tasks=len(symbols) * window_count, counts=counts, cache_cleanup_counts=cache_counts)


def validate_legacy_scope(plan):
    if plan.get('windows') != expected_quarters():
        raise ValueError('Older quarters require the daily-coordinated producer')


def main():
    import msvcrt
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--expected-host', required=True)
    parser.add_argument('--terminal', type=Path, required=True)
    parser.add_argument('--quarter-sha256', required=True)
    args = parser.parse_args()
    if os.name != 'nt' or args.expected_host.casefold() != 'xuanling07' or socket.gethostname().casefold() != 'xuanling07':
        raise ValueError('Run only on designated terminal host')
    terminal = args.terminal.resolve(strict=True)
    sha = args.quarter_sha256
    import re
    if not re.fullmatch(r'[0-9a-f]{64}', sha):
        raise ValueError('Invalid plan hash')
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp, _redact
    config = config_from_environment(os.environ)
    repo = Path(__file__).resolve().parents[3]
    root = repo / 'artifacts/historical/hikyuu/terminal_market_backfill' / sha
    root.mkdir(parents=True, exist_ok=True)
    if (root / 'STOP').exists():
        raise ValueError('STOP marker present; reconcile before resuming')
    ssh = sftp = api = proof = None
    with (root / 'runner.lock').open('a+b') as lock:
        lock.seek(0, os.SEEK_END)
        if lock.tell() == 0:
            lock.write(b'0')
            lock.flush()
        lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        try:
            try:
                from historical.hikyuu.ingest.history_worker_attestation import create_proof
                proof = create_proof(root, sha, Path(__file__).resolve().parent)
                print(json.dumps(dict(status='HISTORY_COOPERATIVE_LOCK_ATTESTED', pid=proof['pid'])), flush=True)
            except Exception as exc:
                # Backfill can continue; daily concurrency remains unavailable.
                print(json.dumps(dict(status='HISTORY_COOPERATIVE_LOCK_UNATTESTED',
                                      error_type=type(exc).__name__)), flush=True)
            ssh, sftp = connect_sftp(config)
            parent = posixpath.dirname(config.remote_root)
            plan_path = posixpath.join(parent, 'hikyuu_market_minute_plans', 'quarter_plan_' + sha + '.json')
            info = sftp.lstat(plan_path)
            if not stat.S_ISREG(info.st_mode) or info.st_size > 8 * 1024 * 1024:
                raise ValueError('Unexpected market plan file')
            with sftp.open(plan_path, 'rb') as stream:
                raw = stream.read(8 * 1024 * 1024 + 1)
            if len(raw) != info.st_size:
                raise ValueError('Market plan changed while reading')
            plan = load_quarter_plan(raw, sha)
            validate_legacy_scope(plan)
            batches, held, floors = market_batches(plan)
            market_root = posixpath.join(parent, 'hikyuu_terminal_samples', 'market-run-' + sha)
            ensure_dir(sftp, market_root)
            from xtquant import xtdata
            api = xtdata
            verify_connection(api, terminal)
            print(json.dumps(dict(status='MARKET_BACKFILL_STARTED', securities=sum(map(len, batches)),
                                  held_symbols=held, batches=len(batches), workers=4,
                                  volume_policy='SOURCE_UNCHANGED'), ensure_ascii=False), flush=True)
            totals = {k: 0 for k in ('ACK_VERIFIED', 'EMPTY_UNRESOLVED', 'REVIEW_REQUIRED', 'PRE_LISTING_EXCLUDED')}
            cache_totals = {k: 0 for k in ('CLEANED', 'NO_FILE', 'DEFERRED', 'COVERED_BY_GROUP')}
            started = time.monotonic()
            for index, symbols in enumerate(batches):
                if (root / 'STOP').exists():
                    raise RuntimeError('STOP requested; progress retained')
                remote_root = market_batch_root(config.remote_root, sha, index)
                batch_remote = posixpath.dirname(remote_root)
                ensure_dir(sftp, batch_remote)
                ensure_dir(sftp, posixpath.join(batch_remote, 'hikyuu_terminal_samples'))
                marker_path = posixpath.join(batch_remote, 'market_done.json')
                receipt_path = root / ('batch-%04d.json' % index)
                if receipt_path.exists():
                    marker = load_state(receipt_path)
                    if marker != marker_for(sha, index, symbols, marker['counts'], marker.get('cache_cleanup_counts')):
                        raise ValueError('Saved batch receipt differs')
                    publish_marker(sftp, marker_path, marker)
                else:
                    if remote_read(sftp, marker_path) is not None:
                        raise ValueError('Remote completion marker has no local receipt')
                    run_plan = dict(window_policy='MARKET_QUARTER_92_V1', cache_group_size=2,
                                    quiet_symbols=True, quarter_plan_sha256=sha, batch_index=index,
                                    beijing_floors=floors, symbols=symbols, windows=plan['windows'])
                    print(json.dumps(dict(status='MARKET_BATCH_STARTED', batch=index + 1,
                                          total_batches=len(batches), symbols=len(symbols))), flush=True)
                    if index == 0:
                        result = run_parallel(run_plan, root, terminal, api)
                    else:
                        result = execute_jobs(run_plan, root, terminal,
                                              [(symbol, plan['windows']) for symbol in symbols], workers=4)
                    counts = {key: result['counts'].get(key, 0) for key in totals}
                    marker = marker_for(sha, index, symbols, counts, result['cache_cleanup_counts'])
                    save(root / ('batch-%04d-summary.json' % index), result)
                    save_state(receipt_path, marker)
                    publish_marker(sftp, marker_path, marker)
                for key in totals:
                    totals[key] += marker['counts'][key]
                for key in cache_totals:
                    cache_totals[key] += marker['cache_cleanup_counts'][key]
                print(json.dumps(dict(status='MARKET_BATCH_FINISHED', batch=index + 1, total_batches=len(batches),
                                      counts=marker['counts'], cache=marker['cache_cleanup_counts'],
                                      elapsed_seconds=round(time.monotonic()-started)),
                                 ensure_ascii=False), flush=True)
            summary = dict(status='MARKET_BACKFILL_CAPTURE_FINISHED_COVERAGE_NOT_VERIFIED', counts=totals,
                           cache_cleanup_counts=cache_totals,
                           held_symbols=held, volume_policy='SOURCE_UNCHANGED', trading_day_completeness_verified=False,
                           elapsed_seconds=round(time.monotonic()-started))
            save(root / 'summary.json', summary)
            print(json.dumps(summary, ensure_ascii=False), flush=True)
        except Exception as exc:
            (root / 'STOP').touch(exist_ok=True)
            message = _redact(type(exc).__name__ + ': ' + str(exc), config)
            print(json.dumps(dict(status='MARKET_BACKFILL_STOPPED_REQUIRES_REVIEW', error=message,
                                  report=str(root)), ensure_ascii=False), flush=True)
            raise SystemExit(1) from None
        finally:
            if proof is not None:
                try:
                    proof_path = root/'cooperative-history.json'
                    if proof_path.is_file() and not proof_path.is_symlink() and load_state(proof_path) == proof:
                        proof_path.unlink()
                except (OSError, ValueError):
                    pass
            if sftp is not None:
                sftp.close()
            if ssh is not None:
                ssh.close()
            if api is not None:
                api.disconnect()
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)


if __name__ == '__main__':
    main()
