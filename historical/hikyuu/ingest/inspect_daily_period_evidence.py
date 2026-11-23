"""Inspect a captured period probe and query bounded open-ended long periods.

No history download, database write or terminal-cache deletion is requested.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import sys
import tempfile

sys.path.insert(0, str(Path.cwd()))
from historical.hikyuu.ingest.collect_terminal_sample import FIELDS, verify_connection
from historical.hikyuu.ingest.market_minute_contract import expected_quarters
from historical.hikyuu.ingest.run_terminal_holdings_backfill import load_state, save
from historical.hikyuu.ingest.terminal_minute_schedule import task_id

MARKET_SHA = '579ab228f75c337b973cb603afc7c24ddae45b8b642084ae330772920d722330'
CODE = '600519.SH'
PERIODS = ('1w', '1mon', '1q', '1hy', '1y')


def load_evidence(path):
    path = Path(path)
    if path.is_symlink() or not path.is_file() or path.name != 'manifest.json':
        raise ValueError('Invalid period evidence manifest')
    manifest = json.loads(path.read_text(encoding='utf-8'))
    if (manifest.get('status') != 'PERIOD_PROBE_CAPTURED_NOT_ACCEPTED' or manifest.get('code') != CODE
            or manifest.get('adjustment') != 'none' or manifest.get('fill_data') is not False
            or manifest.get('database_written') is not False or manifest.get('cache_deleted') is not False):
        raise ValueError('Unexpected period evidence contract')
    entries = manifest.get('periods', [])
    names = [e.get('period') for e in entries]
    if len(names) != 14 or len(set(names)) != 14:
        raise ValueError('Unexpected period evidence entries')
    for entry in entries:
        if entry.get('period') not in ('1m', '5m', '15m', '30m', '1h', '60m', '2h', '120m', '1d', *PERIODS):
            raise ValueError('Unexpected source period')
        views = entry.get('views', [])
        if len(views) != 2 or [v.get('end') for v in views] != ['20261102', '20261103']:
            raise ValueError('Unexpected source evidence dates')
        for view in views:
            if 'file' not in view:
                continue
            expected_name = entry['period'] + '-' + view['end'] + '.csv'
            evidence = path.parent / expected_name
            if (view['file'] != expected_name or evidence.is_symlink() or not evidence.is_file()
                    or hashlib.sha256(evidence.read_bytes()).hexdigest() != view.get('sha256')):
                raise ValueError('Source evidence file changed')
    return {entry['period']: entry for entry in entries}


def alias_comparison(entries, left, right):
    result = []
    for index, end in enumerate(('20261102', '20261103')):
        a, b = entries[left]['views'][index], entries[right]['views'][index]
        comparable = a.get('status') == b.get('status') == 'DATA'
        result.append(dict(end=end, comparable=comparable,
                           raw_equal=(a.get('sha256') == b.get('sha256')) if comparable else None))
    return dict(aliases=[left, right], views=result)


def query_open_end(api, entries, period):
    if period not in PERIODS:
        raise ValueError('Unexpected open-ended period')
    result = api.get_market_data_ex(FIELDS, [CODE], period=period, start_time='20250101000000',
                                    end_time='', count=-1, dividend_type='none', fill_data=False)
    frame = result.get(CODE) if isinstance(result, dict) else None
    if frame is None:
        return dict(period=period, status='NO_FRAME')
    if not set(FIELDS).issubset(frame.columns):
        return dict(period=period, status='MISSING_FIELDS', fields=[str(c) for c in frame.columns])
    last = frame.iloc[-1] if len(frame) else None
    values = {name: str(last[name]) for name in FIELDS} if last is not None else None
    bounded = entries[period]['views'][1]
    return dict(period=period, status='DATA' if len(frame) else 'EMPTY', rows=len(frame),
                first_index=str(frame.index[0]) if len(frame) else None,
                last_index=str(frame.index[-1]) if len(frame) else None,
                bounded_last_index=bounded.get('last_index'),
                last_index_same_as_bounded=(str(frame.index[-1]) == bounded.get('last_index')) if len(frame) else None,
                last_values_same_as_bounded=(values == bounded.get('last_values')) if values else None,
                last_values=values)


def check_finished_history(root):
    marker = load_state(root/'batch-0000.json')
    if (marker.get('schema') != 'terminal-market-quarter-batch-done-v1'
            or marker.get('plan_sha256') != MARKET_SHA or marker.get('batch_index') != 0
            or marker.get('total_tasks') != 900):
        raise ValueError('First historical batch completion marker differs')
    for window in expected_quarters():
        state = load_state(root/'tasks'/(task_id(CODE, window)+'.json'))
        if (state.get('code') != CODE or state.get('start') != window['start']
                or state.get('end') != window['end'] or state.get('status') != 'ACK_VERIFIED'
                or (state.get('cache_cleanup') or {}).get('status') not in
                ('CLEANED', 'NO_FILE', 'DEFERRED', 'COVERED_BY_GROUP')):
            raise ValueError('Probe stock history is not fully complete')


def main():
    import msvcrt
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--terminal', required=True, type=Path)
    parser.add_argument('--manifest', required=True, type=Path)
    args = parser.parse_args()
    if os.name != 'nt' or socket.gethostname().casefold() != 'xuanling07':
        raise ValueError('Run on approved terminal host')
    repo = Path.cwd()
    base = (repo/'artifacts/historical/hikyuu/terminal_daily_period_probe').resolve(strict=True)
    manifest = args.manifest.resolve(strict=True)
    if not manifest.is_relative_to(base):
        raise ValueError('Period manifest outside probe evidence directory')
    entries = load_evidence(manifest)
    root = repo/'artifacts/historical/hikyuu/terminal_market_backfill'/MARKET_SHA
    check_finished_history(root)
    lock_path = root/'symbol_locks'/(CODE+'.lock')
    if lock_path.is_symlink() or not lock_path.is_file():
        raise ValueError('Completed symbol lock is unavailable')
    output = Path(tempfile.mkdtemp(prefix='inspect_', dir=base))
    with lock_path.open('r+b') as lock:
        lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        api = None
        try:
            check_finished_history(root)
            from xtquant import xtdata
            api = xtdata
            verify_connection(api, args.terminal.resolve(strict=True))
            aliases = [alias_comparison(entries, '1h', '60m'), alias_comparison(entries, '2h', '120m')]
            errors = [dict(period=e['period'], **e['download_error'])
                      for e in entries.values() if e.get('download_error')]
            results = []
            for period in PERIODS:
                try:
                    row = query_open_end(api, entries, period)
                except Exception as exc:
                    row = dict(period=period, status='ERROR', error_type=type(exc).__name__, message=str(exc)[:200])
                results.append(row)
            report = dict(status='PERIOD_EVIDENCE_INSPECTED_NOT_ACCEPTED', code=CODE, aliases=aliases,
                          download_errors=errors, open_end=results, production_writes=False,
                          history_download_requested=False, cache_deleted=False,
                          source_manifest=str(manifest))
            save(output/'report.json', report)
            for item in aliases:
                print('ALIAS:', json.dumps(item, ensure_ascii=True), flush=True)
            grouped_errors = {}
            for item in errors:
                key = (item['type'], item['message'])
                grouped_errors.setdefault(key, []).append(item['period'])
            for (error_type, message), periods in grouped_errors.items():
                print('DOWNLOAD_ERROR:', json.dumps(dict(periods=periods, type=error_type, message=message),
                                                     ensure_ascii=True), flush=True)
            for item in results:
                brief = {key: value for key, value in item.items() if key != 'last_values'}
                print('OPEN_END:', json.dumps(brief, ensure_ascii=True), flush=True)
            print(json.dumps(dict(status=report['status'], production_writes=False,
                                  history_download_requested=False, cache_deleted=False,
                                  report=str(output/'report.json')), ensure_ascii=True), flush=True)
        finally:
            if api is not None:
                api.disconnect()
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)


if __name__ == '__main__':
    main()
