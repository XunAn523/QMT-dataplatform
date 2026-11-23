"""2020-2021 minute backfill sharing the installed daily task's coordination."""
import argparse
import json
import os
from pathlib import Path
import posixpath
import re
import shutil
import socket
import tempfile
import time

from historical.hikyuu.ingest.collect_terminal_minute_chunk import process
from historical.hikyuu.ingest.collect_terminal_sample import verify_connection
from historical.hikyuu.ingest.audit_prior_2022_quarters import audit as audit_prior_2022
from historical.hikyuu.ingest.history_worker_attestation import EXPECTED, _finished, create_proof, source_hashes
from historical.hikyuu.ingest.inspect_terminal_market_universe import read_remote
from historical.hikyuu.ingest.market_minute_contract import expected_older_quarters, load_quarter_plan, market_batch_root, market_batches
from historical.hikyuu.ingest.older_backfill_priority import hold_proof_until_safe, wait_for_daily, older_symbol_job, spawn_probe_job
from historical.hikyuu.ingest.older_sftp_retry import connect_with_retry
from historical.hikyuu.ingest.parallel_terminal_backfill import execute_jobs, jobs_for_canary
from historical.hikyuu.ingest.prepare_older_market_quarter_plan import PREVIOUS_SHA, REFERENCE
from historical.hikyuu.ingest.run_terminal_holdings_backfill import DISK_RESERVE, load_state, remote_read, save, save_state
from historical.hikyuu.ingest.run_terminal_market_backfill import ensure_dir, marker_for, publish_marker
from historical.hikyuu.ingest.terminal_minute_schedule import task_id
from historical.hikyuu.ingest.terminal_symbol_coordination import symbol_lock


def canary_then_run(plan, run_root, terminal, api):
    candidates = jobs_for_canary(plan, run_root)
    active_workers = 1
    if len(candidates) >= 2:
        baselines = {}
        evidence = run_root / 'parallel_canary_evidence'
        evidence.mkdir(parents=True, exist_ok=True)
        for symbol, windows in candidates:
            wait_for_daily(run_root / 'STOP')
            if shutil.disk_usage(terminal).free < DISK_RESERVE:
                raise RuntimeError('Terminal disk reserve reached before canary capture')
            verify_connection(api, terminal)
            window = windows[0]
            output = Path(tempfile.mkdtemp(prefix=task_id(symbol, window) + '_', dir=evidence))
            with symbol_lock(run_root, symbol, stop_file=run_root / 'STOP'):
                floor = plan['beijing_floors'].get(symbol)
                effective = max(window['start'], floor) if floor else window['start']
                captured = process(api, symbol, window['start'], window['end'], output,
                                   market_quarter=True, effective_start=effective)
            save(output / 'manifest.json', captured)
            baselines[symbol] = dict(raw_sha256=captured['raw_sha256'],
                                     candidate_sha256=captured['candidate']['sha256'],
                                     source_rows=captured['source_rows'])
        print(json.dumps(dict(status='OLDER_PARALLEL_CANARY_STARTED',
                              symbols=[item[0] for item in candidates])), flush=True)
        probe = execute_jobs(dict(plan, canary_baselines=baselines), run_root, terminal,
                             candidates, workers=len(candidates), job=older_symbol_job)
        if probe['counts'].get('ACK_VERIFIED', 0) < 2 or probe['counts'].get('REVIEW_REQUIRED', 0):
            raise ValueError('Older-quarter canary requires review')
        active_workers = len(candidates)
        print(json.dumps(dict(status='OLDER_PARALLEL_CANARY_FINISHED', counts=probe['counts'])), flush=True)
    result = execute_jobs(plan, run_root, terminal, [(symbol, plan['windows']) for symbol in plan['symbols']],
                          workers=active_workers, job=older_symbol_job)
    return dict(counts=result['counts'], cache_cleanup_counts=result['cache_cleanup_counts'],
                parallel_workers=active_workers, elapsed_seconds=result['elapsed_seconds'])


def load_reference(sftp, parent):
    path = posixpath.join(parent, 'hikyuu_market_minute_plans', REFERENCE)
    reference = json.loads(read_remote(sftp, path, 4096))
    sha = reference.get('plan_sha256', '')
    if (reference.get('schema') != 'terminal-older-quarter-plan-reference-v1'
            or reference.get('previous_plan_sha256') != PREVIOUS_SHA
            or (reference.get('start'), reference.get('end')) != ('20200101', '20211231')
            or not re.fullmatch(r'[0-9a-f]{64}', sha)):
        raise ValueError('Older plan reference invalid')
    return sha


def _lock(lock, stop_file, *, wait):
    import errno
    import msvcrt
    lock.seek(0, os.SEEK_END)
    if not lock.tell(): lock.write(b'0'); lock.flush()
    while True:
        if stop_file.exists(): raise RuntimeError('STOP requested before lock acquisition')
        lock.seek(0)
        try:
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            return
        except OSError as exc:
            if not wait or (exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK)
                            and getattr(exc, 'winerror', None) not in (33, 36)):
                raise
            print('HISTORY_WAITING_FOR_SHARED_GUARD', flush=True)
            time.sleep(10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--terminal', type=Path)
    parser.add_argument('--quarter-sha256')
    parser.add_argument('--print-plan-sha', action='store_true')
    parser.add_argument('--check-multiprocessing', action='store_true')
    args = parser.parse_args()
    if args.check_multiprocessing:
        with tempfile.TemporaryDirectory(prefix='hikyuu-older-spawn-') as temp:
            root = Path(temp)
            jobs = [(code,[dict(start='20211001',end='20211231')]) for code in ('000001.SH','600519.SH')]
            result = execute_jobs({},root,root,jobs,workers=2,job=spawn_probe_job)
        if result['counts'].get('ACK_VERIFIED') != 2 or any(
                item['probe_pid'] == os.getpid() for item in result['symbols']):
            raise RuntimeError('Multiprocessing entry point check failed')
        print(json.dumps(dict(status='OLDER_MULTIPROCESSING_READY', jobs=len(result['symbols']))), flush=True)
        return
    if os.name != 'nt' or socket.gethostname().casefold() != 'xuanling07':
        raise ValueError('Run only on the approved Windows terminal')
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp as connect_once, _redact
    config = config_from_environment(os.environ)
    if posixpath.basename(config.remote_root) != 'qmt_kline': raise ValueError('Unexpected delivery root')
    parent = posixpath.dirname(config.remote_root)
    def connect_sftp(config):
        stop_file = None if args.print_plan_sha else (
            Path.cwd() / 'artifacts/historical/hikyuu/terminal_market_backfill'
            / (args.quarter_sha256 or '') / 'STOP')
        if args.print_plan_sha:
            # This CLI is consumed as a single exact hash by the launcher.
            return connect_with_retry(config, connect_once, emit=lambda _event: None)
        return connect_with_retry(config, connect_once, stop_file=stop_file)
    if args.print_plan_sha:
        ssh, sftp = connect_sftp(config)
        try: print(load_reference(sftp, parent), flush=True)
        finally: sftp.close(); ssh.close()
        return
    if args.terminal is None or not re.fullmatch(r'[0-9a-f]{64}', args.quarter_sha256 or ''):
        raise ValueError('Terminal and plan digest required')
    terminal = args.terminal.resolve(strict=True)
    repo = Path.cwd().resolve(strict=True)
    root = repo / 'artifacts/historical/hikyuu/terminal_market_backfill' / args.quarter_sha256
    shared = root.parent / PREVIOUS_SHA
    if (root.is_symlink() or shared.is_symlink() or not shared.is_dir() or not root.is_dir()
            or root.resolve(strict=True) != root or shared.resolve(strict=True) != shared):
        raise ValueError('Backfill coordination directory missing')
    if not os.path.samefile(root / 'symbol_locks', shared / 'symbol_locks'):
        raise ValueError('Security lock junction does not match daily coordination')
    staged_source = Path(__file__).resolve().parent
    working_source = repo / 'historical/hikyuu/ingest'
    if source_hashes(staged_source) != EXPECTED or source_hashes(working_source) != EXPECTED:
        raise ValueError('Installed daily and historical coordination versions differ')
    if (shared / 'STOP').exists() or (root / 'STOP').exists():
        raise ValueError('A STOP marker requires review')
    if not (shared / 'runner.lock').is_file(): raise ValueError('Shared daily lock missing')
    import msvcrt
    with (root / 'runner.lock').open('a+b') as own, (shared / 'runner.lock').open('r+b') as guard:
        _lock(own, root / 'STOP', wait=False)
        proof = ssh = sftp = api = None
        guard_held = False
        try:
            _lock(guard, root / 'STOP', wait=True)
            guard_held = True
            _finished(shared)
            if (shared / 'STOP').exists(): raise ValueError('Shared daily guard STOP is set')
            proof = create_proof(shared, PREVIOUS_SHA, staged_source)
            print(json.dumps(dict(status='OLDER_HISTORY_COOPERATIVE_LOCK_ATTESTED', pid=proof['pid'])), flush=True)
            ssh, sftp = connect_sftp(config)
            sha = load_reference(sftp, parent)
            if sha != args.quarter_sha256: raise ValueError('Older plan reference changed')
            path = posixpath.join(parent, 'hikyuu_market_minute_plans', 'quarter_plan_' + sha + '.json')
            plan = load_quarter_plan(read_remote(sftp, path, 8 * 1024 * 1024), sha)
            if plan['windows'] != expected_older_quarters() or plan.get('source_quarter_plan_sha256') != PREVIOUS_SHA:
                raise ValueError('Older plan scope differs')
            batches, held, floors = market_batches(plan)
            market_root = posixpath.join(parent, 'hikyuu_terminal_samples', 'market-run-' + sha)
            ensure_dir(sftp, market_root)
            from xtquant import xtdata
            api = xtdata
            verify_connection(api, terminal)
            print(json.dumps(dict(status='OLDER_MARKET_BACKFILL_STARTED', securities=sum(map(len,batches)),
                                  held_symbols=held, start='20200101', end='20211231', batches=len(batches),
                                  workers=4, priority_pause='14:45-18:00_AND_WHILE_DAILY_RUNNING',
                                  volume_policy='SOURCE_UNCHANGED')), flush=True)
            audit_path = root / 'prior-2022-audit.json'
            if audit_path.exists():
                if audit_path.is_symlink() or audit_path.stat().st_size > 1024 * 1024:
                    raise ValueError('Invalid prior 2022 audit')
                prior_audit = load_state(audit_path)
                if (prior_audit.get('status') != 'PRIOR_2022_TASK_RECORDS_SUMMARIZED'
                        or prior_audit.get('total_tasks') != sum(map(len,batches)) * 4):
                    raise ValueError('Prior 2022 audit requires review')
            else:
                wait_for_daily(root / 'STOP')
                print('OLDER_PRIOR_2022_AUDIT_STARTED', flush=True)
                prior_audit = audit_prior_2022(shared,batches,progress=lambda count:print(
                    json.dumps(dict(status='OLDER_PRIOR_2022_AUDIT_PROGRESS',tasks=count)),flush=True))
                save_state(audit_path,prior_audit)
            print(json.dumps(prior_audit,ensure_ascii=True),flush=True)
            totals = {key:0 for key in ('ACK_VERIFIED','EMPTY_UNRESOLVED','REVIEW_REQUIRED','PRE_LISTING_EXCLUDED')}
            cache_totals = {key:0 for key in ('CLEANED','NO_FILE','DEFERRED','COVERED_BY_GROUP')}
            for index, symbols in enumerate(batches):
                wait_for_daily(root / 'STOP')
                # Batch processing or a scheduled pause may outlive an idle SFTP session.
                sftp.close(); ssh.close()
                ssh, sftp = connect_sftp(config)
                remote_root = market_batch_root(config.remote_root, sha, index)
                batch_remote = posixpath.dirname(remote_root)
                ensure_dir(sftp, batch_remote)
                ensure_dir(sftp, posixpath.join(batch_remote, 'hikyuu_terminal_samples'))
                marker_path = posixpath.join(batch_remote, 'market_done.json')
                receipt_path = root / ('batch-%04d.json' % index)
                if receipt_path.exists():
                    marker = load_state(receipt_path)
                    expected = marker_for(sha,index,symbols,marker['counts'],marker.get('cache_cleanup_counts'),8)
                    if marker != expected: raise ValueError('Saved batch receipt differs')
                    publish_marker(sftp, marker_path, marker)
                else:
                    if remote_read(sftp, marker_path) is not None:
                        raise ValueError('Remote completion marker has no local receipt')
                    run_plan = dict(window_policy='MARKET_QUARTER_92_V1',cache_group_size=2,quiet_symbols=True,
                                    quarter_plan_sha256=sha,batch_index=index,beijing_floors=floors,
                                    symbols=symbols,windows=plan['windows'])
                    print(json.dumps(dict(status='OLDER_MARKET_BATCH_STARTED',batch=index+1,
                                          total_batches=len(batches),symbols=len(symbols))), flush=True)
                    if index == 0:
                        result = canary_then_run(run_plan, root, terminal, api)
                    else:
                        result = execute_jobs(run_plan,root,terminal,
                            [(symbol,plan['windows']) for symbol in symbols],workers=4,job=older_symbol_job)
                    counts = {key:result['counts'].get(key,0) for key in totals}
                    marker = marker_for(sha,index,symbols,counts,result['cache_cleanup_counts'],8)
                    save(root / ('batch-%04d-summary.json' % index), result)
                    save_state(receipt_path, marker)
                    sftp.close(); ssh.close()
                    ssh, sftp = connect_sftp(config)
                    publish_marker(sftp, marker_path, marker)
                for key in totals: totals[key] += marker['counts'][key]
                for key in cache_totals: cache_totals[key] += marker['cache_cleanup_counts'][key]
                print(json.dumps(dict(status='OLDER_MARKET_BATCH_FINISHED',batch=index+1,total_batches=len(batches),
                                      counts=marker['counts'],cache=marker['cache_cleanup_counts'])), flush=True)
            summary = dict(status='OLDER_MARKET_BACKFILL_CAPTURE_FINISHED_COVERAGE_NOT_VERIFIED',
                           counts=totals,cache_cleanup_counts=cache_totals,held_symbols=held,
                           start='20200101',end='20211231',volume_policy='SOURCE_UNCHANGED',
                           trading_day_completeness_verified=False)
            save(root / 'summary.json', summary)
            print(json.dumps(summary), flush=True)
        except Exception as exc:
            (root / 'STOP').touch(exist_ok=True)
            print(json.dumps(dict(status='OLDER_MARKET_BACKFILL_STOPPED_REQUIRES_REVIEW',
                                  error=_redact(type(exc).__name__ + ': ' + str(exc),config),
                                  report=str(root))), flush=True)
            raise
        finally:
            for client,method in ((sftp,'close'),(ssh,'close'),(api,'disconnect')):
                if client is not None:
                    try: getattr(client,method)()
                    except Exception as exc:
                        print(json.dumps(dict(status='OLDER_CONNECTION_CLOSE_REQUIRES_REVIEW',
                                              error_type=type(exc).__name__)),flush=True)
            if proof is not None:
                hold_proof_until_safe()
                proof_path = shared / 'cooperative-history.json'
                if proof_path.is_file() and not proof_path.is_symlink() and load_state(proof_path) == proof:
                    proof_path.unlink()
            if guard_held:
                guard.seek(0); msvcrt.locking(guard.fileno(), msvcrt.LK_UNLCK, 1)
            own.seek(0); msvcrt.locking(own.fileno(), msvcrt.LK_UNLCK, 1)


if __name__ == '__main__':
    main()
