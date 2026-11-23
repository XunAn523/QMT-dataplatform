"""Read-only, full-table availability census from the chenhao operator account."""
import datetime as dt
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from audit_hikyuu_daily_release import accepted_expectations
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


BASE_EXPECTED = {
    'hku_base.stock': {'BJ': 356, 'SH': 3839, 'SZ': 4491},
    'hku_base.stkweight': {'BJ': 7803, 'SH': 69324, 'SZ': 112139},
    'hku_base.stkfinance': {'BJ': 353, 'SH': 2586, 'SZ': 3368},
    'hku_base.historyfinance': {'BJ': 6152, 'SH': 132402, 'SZ': 165043},
    'hku_data.day_k': {'BJ': 173672, 'SH': 1550040, 'SZ': 2003049},
    'hku_data.min_k': {'BJ': 41772688, 'SH': 372574312, 'SZ': 482217924},
    'hku_data.min5_k': {'BJ': 8324532, 'SH': 74262846, 'SZ': 96117038},
}
# Compatibility name for callers that audit the accepted historical baseline.
EXPECTED = BASE_EXPECTED
KLINE = {'hku_data.day_k', 'hku_data.min_k', 'hku_data.min5_k'}
FIRST = '2024-03-07'


def check_table(db, table, expected=None, last='2026-10-09', *, first=FIRST):
    expected = BASE_EXPECTED[table] if expected is None else expected
    large = table in {'hku_data.min_k', 'hku_data.min5_k'}
    sql = ('SELECT market,count() AS rows,min(date) AS first,max(date) AS last '
           if table in KLINE else 'SELECT market,count() AS rows ')
    limits = dict(max_rows_to_read=50000000) if table=='hku_data.day_k' else dict(target_scan=large)
    rows = db.rows(sql + f'FROM {table} GROUP BY market ORDER BY market', **limits)
    markets = {row['market']: int(row['rows']) for row in rows}
    if (not markets or not set(markets) <= {'BJ', 'SH', 'SZ'}
            or markets != expected):
        raise ValueError(f'{table} market coverage/count differs: {markets}')
    if table in KLINE:
        if (min(row['first'][:10] for row in rows) != first
                or max(row['last'][:10] for row in rows) != last):
            raise ValueError(f'{table} date bounds differ: {rows}')
    return rows


def accepted_snapshot():
    expected, release = accepted_expectations(BASE_EXPECTED)
    from hikyuu_extended_history import first_dates
    return dict(expected=expected,
                accepted_through=max(release['dates']), first_dates=first_dates())


def validate_snapshot(snapshot):
    if (not isinstance(snapshot, dict)
            or set(snapshot) not in ({'expected', 'accepted_through'}, {'expected','accepted_through','first_dates'})
            or set(snapshot.get('expected', {})) != set(BASE_EXPECTED)):
        raise ValueError('Accepted expectation snapshot has an invalid shape')
    for table, markets in snapshot['expected'].items():
        if (not isinstance(markets, dict)
                or set(markets) != {'BJ', 'SH', 'SZ'}
                or any(isinstance(value, bool) or not isinstance(value, int)
                       or value < 0 for value in markets.values())):
            raise ValueError('Accepted expectation snapshot differs: ' + table)
    try:
        through = dt.date.fromisoformat(snapshot['accepted_through'])
    except (TypeError, ValueError) as exc:
        raise ValueError('Accepted expectation date is invalid') from exc
    if through <= dt.date(2026, 10, 9):
        raise ValueError('Accepted expectation date does not follow history')
    if 'first_dates' in snapshot:
        if set(snapshot['first_dates'])!=KLINE:
            raise ValueError('Accepted K-line first-date scope differs')
        for table,first in snapshot['first_dates'].items():
            if not dt.date(1990,1,1)<=dt.date.fromisoformat(first)<=dt.date.fromisoformat(FIRST):
                raise ValueError('Accepted first date is outside approved history')
            # The privileged snapshot derives bounds from verified append
            # receipts. Minute history may now precede the original QMT window.
    return snapshot


def privileged_accepted_snapshot():
    command = ['sudo', '-n', sys.executable, str(Path(__file__).resolve()),
               '--accepted-snapshot']
    raw = subprocess.check_output(command, text=True, timeout=120)
    return validate_snapshot(json.loads(raw))


def main():
    import pwd

    login = pwd.getpwuid(os.geteuid()).pw_name
    if login != 'chenhao':
        raise ValueError('Run the cross-account audit as chenhao')
    root = BASE / 'cross_account_availability'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    report = dict(status='PRECHECK', production_writes=False, login=login,
                  report_directory=str(output), tables={})
    durable_json(output / 'report.json', report)
    try:
        auth = json.loads(subprocess.check_output(
            ['sudo', '-n', 'python3', '-c', READER], text=True))
        db = MinuteDB(auth)
        snapshot = privileged_accepted_snapshot()
        expected = snapshot['expected']
        accepted_through = snapshot['accepted_through']
        report['accepted_through'] = accepted_through
        for table in expected:
            try:
                report['tables'][table] = check_table(
                    db, table, expected[table], accepted_through,
                    first=snapshot.get('first_dates',{}).get(table,FIRST))
            except Exception as exc:
                report.setdefault('table_errors', {})[table] = str(exc)
            durable_json(output / 'report.json', report)
        if report.get('table_errors'):
            raise ValueError('One or more table checks failed')
        report['status'] = 'CROSS_ACCOUNT_FULL_TABLE_READ_VERIFIED'
        report['limitations'] = ('Separate Linux login and full-table SQL reads; '
                                 'the existing shared ClickHouse credential is used. '
                                 'Per-day/source and native-client checks are separate.')
    except Exception as exc:
        report.update(status='AUDIT_STOPPED_NO_WRITES', error=str(exc))
        raise
    finally:
        durable_json(output / 'report.json', report)
        summary = {name: report[name] for name in (
            'status', 'production_writes', 'login', 'accepted_through',
            'report_directory') if name in report}
        summary['table_rows'] = {
            table: sum(int(row['rows']) for row in rows)
            for table, rows in report['tables'].items()}
        if report.get('table_errors'):
            summary['table_errors'] = report['table_errors']
        if report.get('error'):
            summary['error'] = report['error']
        print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    if sys.argv[1:] == ['--accepted-snapshot']:
        if (os.name != 'posix' or os.geteuid() != 0
                or os.environ.get('SUDO_USER') != 'chenhao'):
            raise ValueError('Accepted snapshot must run through chenhao sudo')
        print(json.dumps(accepted_snapshot(), ensure_ascii=False), flush=True)
    elif sys.argv[1:]:
        raise ValueError('Unexpected arguments')
    else:
        main()
