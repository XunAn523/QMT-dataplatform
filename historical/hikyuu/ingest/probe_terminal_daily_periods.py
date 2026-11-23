"""Capture bounded, unadjusted period evidence for a finished history symbol.

This script downloads terminal sample data, but never writes a database or
deletes caches. It may run while the separate historical backfill is active.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import time

sys.path.insert(0, str(Path.cwd()))
from historical.hikyuu.ingest.collect_terminal_sample import FIELDS, verify_connection
from historical.hikyuu.ingest.market_minute_contract import expected_quarters
from historical.hikyuu.ingest.run_terminal_holdings_backfill import load_state, save
from historical.hikyuu.ingest.terminal_minute_schedule import task_id

MARKET_SHA = '579ab228f75c337b973cb603afc7c24ddae45b8b642084ae330772920d722330'
CODE = '600519.SH'
PERIODS = ('1m', '5m', '15m', '30m', '1h', '60m', '2h', '120m', '1d', '1w', '1mon', '1q', '1hy', '1y')
LONG = frozenset(('1d', '1w', '1mon', '1q', '1hy', '1y'))
ENDS = ('20261102', '20261103')


def check_finished_history(root):
    marker = load_state(root/'batch-0000.json')
    if (marker.get('schema') != 'terminal-market-quarter-batch-done-v1'
            or marker.get('plan_sha256') != MARKET_SHA or marker.get('batch_index') != 0
            or marker.get('total_tasks') != 900):
        raise ValueError('First historical batch completion marker differs')
    for window in expected_quarters():
        state = load_state(root/'tasks'/(task_id(CODE, window)+'.json'))
        if (state.get('code') != CODE or state.get('start') != window['start']
                or state.get('end') != window['end'] or state.get('status') != 'ACK_VERIFIED'):
            raise ValueError('Probe stock history not fully acknowledged')
        if (state.get('cache_cleanup') or {}).get('status') not in ('CLEANED', 'NO_FILE', 'DEFERRED', 'COVERED_BY_GROUP'):
            raise ValueError('Probe stock history cache operation is incomplete')


def capture_period(api, code, period, output):
    if code != CODE or period not in PERIODS:
        raise ValueError('Probe request outside approved sample scope')
    start = '20260101' if period in LONG else '20261030'
    download_error = None
    try:
        api.download_history_data(code, period, start+'000000', '20261103235959', incrementally=False)
    except Exception as exc:
        download_error = dict(type=type(exc).__name__, message=str(exc)[:200])
    views = []
    for end in ENDS:
        try:
            result = api.get_market_data_ex(FIELDS, [code], period=period, start_time=start+'000000',
                end_time=end+'235959', count=-1, dividend_type='none', fill_data=False)
            frame = result.get(code) if isinstance(result, dict) else None
            if frame is None:
                views.append(dict(end=end, status='NO_FRAME'))
                continue
            columns = [str(c) for c in frame.columns]
            if not set(FIELDS).issubset(columns):
                views.append(dict(end=end, status='MISSING_FIELDS', fields=columns))
                continue
            raw = frame.to_csv(index=True, index_label='source_index').encode('utf-8')
            filename = period + '-' + end + '.csv'
            (output/filename).write_bytes(raw)
            last = frame.iloc[-1] if len(frame) else None
            views.append(dict(end=end, status='DATA' if len(frame) else 'EMPTY', rows=len(frame),
                              first_index=str(frame.index[0]) if len(frame) else None,
                              last_index=str(frame.index[-1]) if len(frame) else None,
                              last_values={name: str(last[name]) for name in FIELDS} if last is not None else None,
                              file=filename, sha256=hashlib.sha256(raw).hexdigest()))
        except Exception as exc:
            views.append(dict(end=end, status='ERROR', error_type=type(exc).__name__, message=str(exc)[:200]))
    before, after = views
    return dict(period=period, download_error=download_error, views=views,
                same_last_index=(before.get('last_index') == after.get('last_index')
                                 if before.get('last_index') and after.get('last_index') else None),
                last_values_changed=(before.get('last_values') != after.get('last_values')
                                     if before.get('last_values') and after.get('last_values') else None))


def main():
    import msvcrt
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--terminal', type=Path, required=True)
    args = parser.parse_args()
    if os.name != 'nt' or socket.gethostname().casefold() != 'xuanling07':
        raise ValueError('Run on the approved Windows terminal host')
    repo = Path.cwd()
    root = repo/'artifacts/historical/hikyuu/terminal_market_backfill'/MARKET_SHA
    check_finished_history(root)
    lock_path = root/'symbol_locks'/(CODE+'.lock')
    if lock_path.is_symlink() or not lock_path.is_file():
        raise ValueError('Completed symbol lock is unavailable')
    base = repo/'artifacts/historical/hikyuu/terminal_daily_period_probe'
    base.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='probe_', dir=base))
    with lock_path.open('r+b') as lock:
        lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        api = None
        try:
            check_finished_history(root)
            from xtquant import xtdata
            api = xtdata
            connection = verify_connection(api, args.terminal.resolve(strict=True))
            reports = []
            for period in PERIODS:
                report = capture_period(api, CODE, period, output)
                reports.append(report)
                before, after = report['views']
                print(json.dumps(dict(period=period, rows_before=before.get('rows'),
                    rows_after=after.get('rows'), status_before=before['status'], status_after=after['status'],
                    last_before=before.get('last_index'), last_after=after.get('last_index'),
                    same_last_index=report['same_last_index'], last_values_changed=report['last_values_changed'],
                    download_error=report['download_error']['type'] if report['download_error'] else None,
                    error_before=before.get('error_type'), error_after=after.get('error_type')),
                    ensure_ascii=True), flush=True)
            manifest = dict(status='PERIOD_PROBE_CAPTURED_NOT_ACCEPTED', code=CODE, adjustment='none', fill_data=False,
                source_policy='SOURCE_UNCHANGED', market_data_download_requested=True,
                database_written=False, cache_deleted=False,
                connection=connection, periods=reports)
            save(output/'manifest.json', manifest)
            print(json.dumps(dict(status=manifest['status'], code=CODE, periods=len(reports),
                                  database_written=False, cache_deleted=False,
                                  report=str(output/'manifest.json')), ensure_ascii=True), flush=True)
        finally:
            if api is not None:
                api.disconnect()
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)


if __name__ == '__main__':
    main()
