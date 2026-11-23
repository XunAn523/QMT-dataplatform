"""Bounded daily adjustment evidence around SH600000's 2020-07-23 event."""
import argparse
from datetime import datetime, timezone
import hashlib
import importlib.metadata
import json
from pathlib import Path
import subprocess
import tempfile

from historical.hikyuu.ingest.collect_terminal_sample import FIELDS, validate_request, verify_connection

CODE = '600000.SH'
WINDOWS = {'wide': ('20200701', '20200807'), 'short': ('20200720', '20200731')}
MODES = ('none', 'back', 'back_ratio')
CASES = {
    'pudong': (CODE, '20200723', WINDOWS),
    'guanggang': ('600894.SH', '20060417', {'wide': ('20060101', '20060428'), 'short': ('20060201', '20060428')}),
    'langqi': ('000523.SZ', '20051230', {'wide': ('20050101', '20060120'), 'short': ('20050701', '20060113')}),
}


def read_bars(api, mode, window, full_history=False, case='pudong'):
    code, event, windows = CASES[case]
    if full_history and case != 'pudong':
        raise ValueError('Full history is only configured for Pudong')
    if mode not in MODES or window not in windows:
        raise ValueError('Unexpected sample parameters')
    start, end = windows[window]
    if full_history and window == 'wide':
        start = '19991110'
    frame = api.get_local_data(
        FIELDS, [code], period='1d', start_time=start + '000000',
        end_time=end + '235959', count=-1, dividend_type=mode, fill_data=False,
    ).get(code)
    if frame is None or frame.empty:
        raise ValueError('Empty sample: ' + window + '/' + mode)
    if not set(FIELDS).issubset(frame.columns):
        raise ValueError('Missing fields: ' + window + '/' + mode)
    if frame.index.has_duplicates or not frame.index.is_monotonic_increasing:
        raise ValueError('Duplicate or unordered daily index')
    if frame[FIELDS].isna().any().any():
        raise ValueError('Null daily fields')
    dates = frame.index.astype(str)
    if any(len(day) != 8 or not day.isdigit() or not start <= day <= end for day in dates):
        raise ValueError('Unexpected daily index format/range')
    if not any(day < event for day in dates) or event not in dates or not any(day > event for day in dates):
        raise ValueError('Sample does not span event day')
    if full_history and window == 'wide' and dates[0] != start:
        raise ValueError('History does not reach listing-date anchor')
    return frame


def save_frame(output, name, frame):
    path = output / name
    with path.open('x', encoding='utf-8-sig', newline='') as stream:
        frame.to_csv(stream, index=True, index_label='source_index')
    return {'file': name, 'rows': len(frame), 'sha256': hashlib.sha256(path.read_bytes()).hexdigest(),
            'first_index': str(frame.index[0]), 'last_index': str(frame.index[-1]),
            'fields': [str(c) for c in frame.columns],
            'field_types': {str(k): str(v) for k, v in frame.dtypes.items()}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--expected-host', required=True)
    parser.add_argument('--terminal', type=Path, required=True)
    parser.add_argument('--case', choices=tuple(CASES), default='pudong')
    parser.add_argument('--full-history', action='store_true',
                        help='Extend daily evidence to listing date 19991110; still ends 20200807')
    args = parser.parse_args()
    code, event, configured_windows = CASES[args.case]
    if args.full_history and args.case != 'pudong':
        parser.error('--full-history is only configured for pudong')
    windows = dict(configured_windows)
    if args.full_history:
        windows['wide'] = ('19991110', '20200807')
    validate_request(args.expected_host, code, windows['wide'][0])
    repo = Path(__file__).resolve().parents[3]
    base = repo / 'artifacts/historical/hikyuu/terminal_adjustment'
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix=code[:6] + '_' + ('history_' if args.full_history else 'event' + event + '_'), dir=base))
    report = {'status': 'STARTED', 'symbol': code, 'event_date': event, 'case': args.case,
              'windows': windows, 'full_history_requested': args.full_history,
              'files': [], 'window_comparison': {},
              'started_utc': datetime.now(timezone.utc).isoformat(),
              'production_writes': False, 'cache_deleted': False,
              'limitations': 'Evidence only; continuity, historical corporate actions and Hikyuu adjustment comparison remain unverified.'}
    api = None
    try:
        report['git_commit'] = subprocess.check_output(['git', '-C', str(repo), 'rev-parse', 'HEAD'], text=True).strip()
        report['packages'] = {name: importlib.metadata.version(name) for name in ('xtquant', 'pandas', 'numpy')}
        from xtquant import xtdata
        api = xtdata
        report['connection'] = verify_connection(api, args.terminal.resolve(strict=True))
        begin, end = windows['wide']
        api.download_history_data(code, '1d', begin + '000000', end + '235959', incrementally=False)
        before = api.get_divid_factors(code, '', '')
        if before is None or before.empty:
            raise ValueError('No terminal dividend events returned')
        report['files'].append(save_frame(out, 'dividends-before.csv', before))
        frames = {}
        for window in windows:
            for mode in MODES:
                frame = read_bars(api, mode, window, full_history=args.full_history, case=args.case)
                frames[window, mode] = frame
                detail = save_frame(out, window + '-' + mode + '.csv', frame)
                detail.update(window=window, mode=mode)
                report['files'].append(detail)
                print('{} {} rows={} range={}..{}'.format(window, mode, len(frame),
                      detail['first_index'], detail['last_index']), flush=True)
            baseline = frames[window, 'none']
            if any(not frames[window, mode].index.equals(baseline.index) for mode in MODES):
                raise ValueError('Different date keys across adjustment modes')
        for mode in MODES:
            wide, short = frames['wide', mode], frames['short', mode]
            start, end = windows['short']
            dates = wide.index.astype(str)
            subset = wide.loc[(dates >= start) & (dates <= end), FIELDS]
            if not subset.index.equals(short.index):
                raise ValueError('Different date keys for overlapping query windows')
            differences = (subset - short[FIELDS]).abs()
            report['window_comparison'][mode] = {
                'different_rows': int(differences.ne(0).any(axis=1).sum()),
                'max_abs_by_field': {str(k): float(v) for k, v in differences.max().items()},
            }
        after = api.get_divid_factors(code, '', '')
        if after is None or after.empty:
            raise ValueError('Dividend events disappeared during capture')
        report['files'].append(save_frame(out, 'dividends-after.csv', after))
        report['dividend_snapshot_stable'] = bool(before.equals(after))
        if not report['dividend_snapshot_stable']:
            raise ValueError('Dividend snapshot changed during capture; preserve and retry')
        report['status'] = 'ADJUSTMENT_EVIDENCE_CAPTURED_NOT_ACCEPTED'
    except Exception as exc:
        report.update(status='FAILED_PARTIAL_PRESERVED', error_type=type(exc).__name__, error=str(exc)[:300])
    finally:
        try:
            if api is not None:
                api.disconnect()
        finally:
            report['finished_utc'] = datetime.now(timezone.utc).isoformat()
            (out / 'manifest.json').write_text(json.dumps(report, ensure_ascii=True, indent=2), encoding='utf-8')
            print('STATUS: ' + report['status'])
            if 'error' in report:
                print('ERROR: ' + report['error'])
            else:
                print('DIVIDENDS: rows={} stable={}'.format(len(before), report['dividend_snapshot_stable']))
                print('WINDOW_DIFFERENT_ROWS: ' + json.dumps({k: v['different_rows'] for k, v in report['window_comparison'].items()}))
            print('REPORT: ' + str(out / 'manifest.json'))
    return 0 if report['status'] == 'ADJUSTMENT_EVIDENCE_CAPTURED_NOT_ACCEPTED' else 1


if __name__ == '__main__':
    raise SystemExit(main())
