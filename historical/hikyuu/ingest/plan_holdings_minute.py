"""Read-only inventory and reverse-month windows for selected holdings' 1m history."""
import argparse
import datetime as dt
import json
from pathlib import Path
import re
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json


def validate_symbols(symbols):
    if not symbols or len(set(symbols)) != len(symbols):
        raise ValueError('Expected nonempty unique symbols')
    if any(not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', symbol) for symbol in symbols):
        raise ValueError('Expected six digits followed by .SH, .SZ or .BJ')
    return sorted(symbols)


def reverse_months(start, end):
    if start > end:
        raise ValueError('Start is after end')
    day = end
    while day >= start:
        month_start = day.replace(day=1)
        first = max(start, month_start)
        yield dict(start=first.isoformat(), end=day.isoformat())
        day = month_start - dt.timedelta(days=1)


def inventory(db, symbols, start, end, progress=None):
    symbols = validate_symbols(symbols)
    windows = list(reverse_months(start, end))
    results = []
    for symbol in symbols:
        code, market = symbol.split('.')
        where = "market='" + market + "' AND code='" + code + "'"
        totals = db.rows('SELECT count() AS rows, uniqExact(date) AS unique_dates, '
            'toString(min(date)) AS first, toString(max(date)) AS last '
            'FROM hku_data.min_k WHERE ' + where, target_scan=True)[0]
        rows = db.rows('SELECT toString(toDate(date)) AS day, count() AS rows, '
            'uniqExact(date) AS unique_dates FROM hku_data.min_k WHERE ' + where
            + " AND date >= toDateTime('" + start.isoformat() + " 00:00:00')"
            + " AND date < toDateTime('" + (end + dt.timedelta(days=1)).isoformat() + " 00:00:00')"
            + ' GROUP BY day ORDER BY day DESC', target_scan=True)
        dates = [r['day'] for r in rows]
        if len(set(dates)) != len(dates):
            raise ValueError('Daily inventory returned duplicate days')
        if any(int(r['unique_dates']) > int(r['rows']) for r in rows):
            raise ValueError('Invalid database aggregate')
        total = int(totals['rows'])
        unique = int(totals['unique_dates'])
        if unique > total:
            raise ValueError('Invalid total database aggregate')
        results.append(dict(symbol=symbol, existing_rows=total,
            existing_first=totals['first'] if total else None,
            existing_last=totals['last'] if total else None,
            duplicate_rows=total-unique, existing_days_in_range=len(rows), days=rows))
        if progress:
            progress(len(results), len(symbols))
    return dict(status='HOLDINGS_MINUTE_INVENTORY_NO_WRITES', production_writes=False,
        period='1m', adjustment='none', start=start.isoformat(), end=end.isoformat(),
        symbols=results, reverse_month_windows=windows,
        limitations=['Calendar windows are not trading-day or source-availability assertions',
                     'Daily presence does not establish intraday completeness',
                     'Inventory is not permission to insert or replace data'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--symbol', action='append', required=True)
    parser.add_argument('--start', default='2020-01-01', type=dt.date.fromisoformat)
    parser.add_argument('--end', default='2024-03-06', type=dt.date.fromisoformat)
    args = parser.parse_args()
    validate_symbols(args.symbol)
    list(reverse_months(args.start, args.end))
    _, db = auth_and_db()
    def progress(completed, total):
        if completed % 5 == 0 or completed == total:
            print('INVENTORY_PROGRESS: {}/{}'.format(completed, total), flush=True)

    report = inventory(db, args.symbol, args.start, args.end, progress=progress)
    root = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance/holdings_minute_inventory'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='inventory_', dir=root)) / 'report.json'
    durable_json(output, report)
    print(json.dumps(dict(status=report['status'], production_writes=False,
        symbol_count=len(report['symbols']),
        symbols_without_rows=[r['symbol'] for r in report['symbols'] if not r['existing_rows']],
        symbols_with_duplicates=[r['symbol'] for r in report['symbols'] if r['duplicate_rows']],
        reverse_months=len(report['reverse_month_windows']), report=str(output)), ensure_ascii=False))


if __name__ == '__main__':
    main()
