"""Bounded per-symbol processes for the existing resumable minute backfill."""
from collections import Counter
from concurrent.futures import ProcessPoolExecutor, as_completed
import json
import multiprocessing
import os
from pathlib import Path
import tempfile
import time

from historical.hikyuu.ingest.collect_terminal_minute_chunk import process
from historical.hikyuu.ingest.collect_terminal_sample import verify_connection
from historical.hikyuu.ingest.run_terminal_holdings_backfill import load_state, run, save
from historical.hikyuu.ingest.terminal_minute_schedule import task_id
from historical.hikyuu.ingest.terminal_symbol_coordination import symbol_lock

MAX_WORKERS = 4
FINISHED = {'ACK_VERIFIED', 'EMPTY_UNRESOLVED', 'REVIEW_REQUIRED', 'PRE_LISTING_EXCLUDED'}


def symbol_job(plan, run_root, terminal_root, symbol, windows):
    """Each process owns its terminal client and SFTP session for one symbol."""
    run_root, terminal_root = Path(run_root), Path(terminal_root)
    if (run_root / 'STOP').exists():
        return dict(status='STOPPED_BY_USER', counts={})
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp
    from xtquant import xtdata
    with symbol_lock(run_root, symbol, stop_file=run_root/'STOP'):
        config = config_from_environment(os.environ)
        api = xtdata
        ssh = sftp = None
        try:
            connection = verify_connection(api, terminal_root)
            ssh, sftp = connect_sftp(config)
            subset = dict(plan, symbols=[symbol], windows=windows)
            remote_root = config.remote_root
            if plan.get('window_policy') == 'MARKET_QUARTER_92_V1':
                from historical.hikyuu.ingest.market_minute_contract import market_batch_root
                remote_root = market_batch_root(config.remote_root, plan['quarter_plan_sha256'], plan['batch_index'])
            return run(api, sftp, remote_root, subset, run_root, terminal_root,
                       data_dir=Path(connection['data_directory']).resolve(strict=True),
                       expected_sample=plan.get('canary_baselines', {}).get(symbol))
        finally:
            if sftp is not None:
                sftp.close()
            if ssh is not None:
                ssh.close()
            api.disconnect()


def jobs_for_canary(plan, run_root, limit=MAX_WORKERS):
    jobs = []
    for symbol in plan['symbols']:
        candidate = None
        cache_in_flight = False
        for window in plan['windows']:
            floor = plan.get('beijing_floors', {}).get(symbol)
            if floor and window['end'] < floor:
                continue
            path = run_root / 'tasks' / (task_id(symbol, window) + '.json')
            state = load_state(path) if path.exists() else {'status': 'PENDING'}
            cache_status = state.get('cache_cleanup', {}).get('status')
            if cache_status is not None and cache_status not in ('CLEANED', 'NO_FILE', 'DEFERRED', 'COVERED_BY_GROUP'):
                cache_in_flight = True
            status = state['status']
            if candidate is None and status not in FINISHED:
                if status in ('PENDING', 'COLLECTING'):
                    candidate = window
                else:
                    # The first unfinished window must resume before later ones.
                    candidate = False
        if candidate and not cache_in_flight:
            jobs.append((symbol, [candidate]))
        if len(jobs) == limit:
            break
    return jobs


def execute_jobs(plan, run_root, terminal_root, jobs, *, workers=MAX_WORKERS, job=symbol_job):
    """Every stock is submitted once; failures signal all workers to stop safely."""
    if not 1 <= workers <= MAX_WORKERS:
        raise ValueError('Parallel worker limit invalid')
    symbols = [symbol for symbol, _ in jobs]
    if len(symbols) != len(set(symbols)):
        raise ValueError('A stock cannot run concurrently with itself')
    totals, cache, outputs = Counter(), Counter(), []
    started = time.monotonic()
    with ProcessPoolExecutor(max_workers=workers, mp_context=multiprocessing.get_context('spawn')) as executor:
        futures = {executor.submit(job, plan, str(run_root), str(terminal_root), symbol, windows): symbol
                   for symbol, windows in jobs}
        try:
            for future in as_completed(futures):
                symbol = futures[future]
                result = future.result()
                if result['status'] not in ('RUN_FINISHED_WITH_UNRESOLVED',
                                             'RUN_CAPTURED_CHUNKS_ACKED_COVERAGE_NOT_VERIFIED'):
                    raise RuntimeError('Parallel symbol stopped before completion: ' + symbol)
                totals.update(result['counts'])
                cache.update(result['cache_cleanup_counts'])
                outputs.append(dict(code=symbol, **result))
                if plan.get('quiet_symbols') and len(outputs) % 25 == 0:
                    print(json.dumps(dict(status='MARKET_BATCH_PROGRESS', completed=len(outputs),
                                          total=len(symbols))), flush=True)
        except BaseException:
            (run_root / 'STOP').touch(exist_ok=True)
            for pending in futures:
                pending.cancel()
            raise
    return dict(counts=dict(totals), cache_cleanup_counts=dict(cache),
                symbols=outputs, elapsed_seconds=round(time.monotonic() - started, 2))


def run_parallel(plan, run_root, terminal_root, api):
    canary = jobs_for_canary(plan, run_root)
    active_workers = 1
    if len(canary) >= 2:
        baselines = {}
        evidence_root = run_root / 'parallel_canary_evidence'
        evidence_root.mkdir(parents=True, exist_ok=True)
        for symbol, windows in canary:
            if (run_root / 'STOP').exists():
                raise RuntimeError('STOP requested during serial comparison')
            window = windows[0]
            output = Path(tempfile.mkdtemp(prefix=task_id(symbol, window) + '_', dir=evidence_root))
            with symbol_lock(run_root, symbol, stop_file=run_root/'STOP'):
                if plan.get('window_policy') == 'MARKET_QUARTER_92_V1':
                    floor = plan.get('beijing_floors', {}).get(symbol)
                    effective = max(window['start'], floor) if floor else window['start']
                    captured = process(api, symbol, window['start'], window['end'], output,
                                       market_quarter=True, effective_start=effective)
                else:
                    captured = process(api, symbol, window['start'], window['end'], output)
            save(output / 'manifest.json', captured)
            baselines[symbol] = dict(raw_sha256=captured['raw_sha256'],
                candidate_sha256=captured['candidate']['sha256'], source_rows=captured['source_rows'])
        print(json.dumps(dict(status='PARALLEL_CANARY_STARTED', symbols=[c for c, _ in canary],
                              workers=len(canary)), ensure_ascii=False), flush=True)
        probe = execute_jobs(dict(plan, canary_baselines=baselines), run_root, terminal_root,
                             canary, workers=len(canary))
        print(json.dumps(dict(status='PARALLEL_CANARY_FINISHED', counts=probe['counts'],
                              cache_cleanup_counts=probe['cache_cleanup_counts'],
                              elapsed_seconds=probe['elapsed_seconds']), ensure_ascii=False), flush=True)
        if (probe['counts'].get('ACK_VERIFIED', 0) < 2
                or probe['counts'].get('REVIEW_REQUIRED', 0)
                or (plan.get('window_policy') != 'MARKET_QUARTER_92_V1'
                    and probe['cache_cleanup_counts'].get('DEFERRED', 0))):
            raise ValueError('Parallel canary did not establish safe multi-symbol operation')
        active_workers = len(canary)
    print(json.dumps(dict(status='PARALLEL_BACKFILL_STARTED', symbols=len(plan['symbols']),
                          workers=active_workers), ensure_ascii=False), flush=True)
    result = execute_jobs(plan, run_root, terminal_root,
        [(symbol, plan['windows']) for symbol in plan['symbols']], workers=active_workers)
    count_keys = ('ACK_VERIFIED', 'EMPTY_UNRESOLVED', 'REVIEW_REQUIRED')
    if plan.get('window_policy') == 'MARKET_QUARTER_92_V1':
        count_keys += ('PRE_LISTING_EXCLUDED',)
    counts = {key: result['counts'].get(key, 0) for key in count_keys}
    cache = {key: result['cache_cleanup_counts'].get(key, 0)
             for key in ('CLEANED', 'NO_FILE', 'DEFERRED', 'COVERED_BY_GROUP')}
    return dict(status='RUN_FINISHED_WITH_UNRESOLVED' if counts['EMPTY_UNRESOLVED'] or counts['REVIEW_REQUIRED']
                or cache['DEFERRED'] else 'RUN_CAPTURED_CHUNKS_ACKED_COVERAGE_NOT_VERIFIED',
                counts=counts, cache_cleanup_counts=cache, trading_day_completeness_verified=False,
                parallel_workers=active_workers, elapsed_seconds=result['elapsed_seconds'])
