"""Bounded read-only TDX detail study. No database or service operations."""
import argparse
import datetime as dt
import gzip
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import time
from zoneinfo import ZoneInfo

SAMPLES = [('EQUITY', 'SH', '600519'), ('EQUITY', 'SH', '600030'),
           ('EQUITY', 'SZ', '000001'), ('EQUITY', 'SZ', '300750'),
           ('EQUITY', 'BJ', '920799'), ('INDEX', 'SH', '000001'),
           ('INDEX', 'SZ', '399001'), ('INDEX', 'BJ', '899050'),
           ('FUND', 'SH', '510300'), ('FUND', 'SH', '501023'),
           ('FUND', 'SZ', '159915'), ('FUND', 'SZ', '160105')]
MARKETS = {'SH': 1, 'SZ': 0, 'BJ': 2}
HISTORICAL = [20000609, 20050610, 20100611, 20150612, 20200612,
              20240307, 20250919, 20260116]


def fetch_day(call, dataset, market, code, day):
    if dataset == 'TIMELINE':
        rows = call('get_history_minute_time_data', market, code, day)
        return rows, {'status': 'EMPTY' if not rows else (
            'EXPECTED_240' if len(rows) == 240 else 'ROW_COUNT_REVIEW'), 'pages': 1}
    pages = []
    hashes = set()
    for page in range(21):
        rows = call('get_history_transaction_data', market, code, page * 2000, 2000, day)
        if not rows:
            return pages, {'status': 'EMPTY' if not pages else 'EMPTY_END_OBSERVED',
                           'pages': page, 'cap_reached': False}
        digest = hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()
        if digest in hashes:
            raise ValueError('Repeated full page; cannot establish pagination completeness')
        hashes.add(digest)
        pages.extend(rows)  # Preserve returned order and identical trades within pages.
    overflow = call('get_history_transaction_data', market, code, 42000, 1, day)
    return pages, {'status': 'CAP_EXCEEDED' if overflow else 'EMPTY_END_OBSERVED',
                   'pages': 21, 'cap_reached': bool(overflow)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--through', required=True, type=dt.date.fromisoformat)
    args = parser.parse_args()
    if args.through >= dt.datetime.now(ZoneInfo('Asia/Shanghai')).date():
        parser.error('Use a completed date before today; this is a history study')
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'historical/hikyuu/migration'))
    from hikyuu_daily_incremental import connect_tdx
    from test_qmt_isolated import BASE
    root = BASE / 'detail_feasibility_20261026'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    dates = set(HISTORICAL)
    for offset in range(7):
        date = args.through - dt.timedelta(days=offset)
        if date.weekday() < 5:
            dates.add(int(date.strftime('%Y%m%d')))
    dates = sorted(day for day in dates if day <= int(args.through.strftime('%Y%m%d')))
    results = []
    api = None
    calls = retries = 0
    started = time.monotonic()

    def call(method, *values):
        nonlocal api, calls, retries
        for attempt in range(3):
            time.sleep(0.1)  # One connection, at most ten requests/sec, including retries.
            calls += 1
            try:
                if api is None:
                    api = connect_tdx()
                rows = getattr(api, method)(*values)
                if not isinstance(rows, list):
                    raise ConnectionError('Non-list TDX response, not an empty trading day')
                return rows
            except Exception:
                if api is not None:
                    try:
                        api.disconnect()
                    except Exception:
                        pass
                    api = None
                if attempt == 2:
                    raise
                retries += 1

    try:
        for kind, market, code in SAMPLES:
            for day in dates:
                for dataset in ('TIMELINE', 'TRANSACTION'):
                    before = time.monotonic()
                    row = dict(kind=kind, market=market, code=code, day=day, dataset=dataset)
                    try:
                        rows, stats = fetch_day(call, dataset, MARKETS[market], code, day)
                        raw = json.dumps(rows, ensure_ascii=False, separators=(',', ':')).encode()
                        packed = gzip.compress(raw, mtime=0)
                        filename = f'{market}{code}-{day}-{dataset}.json.gz'
                        (output / filename).write_bytes(packed)
                        row.update(stats, rows=len(rows), json_bytes=len(raw), gzip_bytes=len(packed),
                                   payload_file=filename, sha256=hashlib.sha256(packed).hexdigest())
                    except Exception as exc:
                        row.update(status='ERROR', error=f'{type(exc).__name__}: {exc}')
                    row['seconds'] = round(time.monotonic() - before, 3)
                    results.append(row)
                    with (output / 'details.jsonl').open('a', encoding='utf-8') as stream:
                        stream.write(json.dumps(row, ensure_ascii=False) + '\n')
            print(json.dumps(dict(identity=market+code, status='SAMPLED',
                                  errors=sum(r['status']=='ERROR' for r in results
                                             if r['market']==market and r['code']==code))), flush=True)
    finally:
        if api is not None:
            api.disconnect()
    report = dict(status='TDX_DETAIL_FEASIBILITY_SAMPLED_NO_WRITES', production_writes=False,
                  through=args.through.isoformat(), sample_identities=len(SAMPLES), dates=dates,
                  requests=calls, retries=retries, elapsed_seconds=round(time.monotonic()-started, 2),
                  source_errors=sum(r['status']=='ERROR' for r in results),
                  cap_exceeded=sum(r['status']=='CAP_EXCEEDED' for r in results),
                  datasets={name: dict(
                      nonempty_sessions=sum(r.get('rows', 0)>0 for r in results if r['dataset']==name),
                      rows=sum(r.get('rows', 0) for r in results if r['dataset']==name),
                      gzip_bytes=sum(r.get('gzip_bytes', 0) for r in results if r['dataset']==name),
                      seconds=round(sum(r['seconds'] for r in results if r['dataset']==name), 2))
                      for name in ('TIMELINE', 'TRANSACTION')},
                  report_directory=str(output),
                  limitations='Date-grid sampling, not continuous coverage or exact boundary proof. '
                  'Empty can mean prelisting, suspension, unsupported identity or missing history. '
                  'JSON sizes are not ClickHouse storage estimates. TDX trades are not exchange L2 ticks.')
    (output / 'report.json').write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    print(json.dumps(report, ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
