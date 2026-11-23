"""Read-only final coverage/count/cutoff audit of QMT 1m and 5m imports."""
import datetime as dt
import json
from pathlib import Path
import subprocess
import tempfile
import time

from import_first_daily_batch import Database, durable_json
from import_first_minute_day import COLUMNS, MinuteDB, PUBLISHED
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


PERIODS = {'1m': 'min_k', '5m': 'min5_k'}
INDEX_ROWS = {'1m': 83395983, '5m': 16741019}
FIRST = dt.date(2024, 3, 7)
LAST = dt.date(2026, 10, 9)


def receipt_totals(period):
    root = BASE / 'minute_production' / period
    dates = set()
    rows = 0
    for receipt in sorted(root.glob('*/completed.json')):
        item = json.loads(receipt.read_text(encoding='utf-8'))
        day = dt.date.fromisoformat(item['date'])
        if (day < FIRST or day > LAST or receipt.parent.name != item['date']
                or item['period'] != period or item['target'] != PERIODS[period]
                or item['status'] not in ('IMPORTED_AND_VERIFIED', 'ALREADY_PRESENT_AND_VERIFIED')
                or item['date'] in dates or item['source_rows'] <= 0
                or item.get('client_sample_rows', 0) <= 0
                or sum(market['rows'] for market in item['expected_by_market']) != item['source_rows']
                or any(market['rows'] != market['unique_keys']
                       for market in item['expected_by_market'])):
            raise ValueError('Invalid or duplicate minute completion receipt: ' + str(receipt))
        dates.add(item['date'])
        rows += item['source_rows']
    return dates, rows


def published_days_query():
    return ('SELECT toString(trade_date) AS day FROM qmt_history_dev.qmt_kline_1d_raw '
            f"WHERE trade_date BETWEEN toDate('{FIRST.isoformat()}') "
            f"AND toDate('{LAST.isoformat()}') AND adjustment='none' AND {PUBLISHED} "
            'GROUP BY trade_date ORDER BY trade_date')


def main():
    started = time.monotonic()
    root = BASE / 'minute_completion_audit'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    report = dict(status='PRECHECK', production_writes=False,
                  report_directory=str(output), by_period={})
    durable_json(output / 'report.json', report)
    try:
        auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
        db = MinuteDB(auth)
        source_db = Database(auth)
        source_days = {row['day'] for row in source_db.rows(published_days_query())}
        if (len(source_days) != 627 or not source_days
                or min(source_days) != FIRST.isoformat()
                or max(source_days) != LAST.isoformat()):
            raise ValueError('Published QMT daily date set changed within audit window: '
                             f'count={len(source_days)}, first={min(source_days, default=None)}, '
                             f'last={max(source_days, default=None)}')
        report['published_qmt_days'] = len(source_days)
        parts = {row['table']: int(row['rows']) for row in db.rows(
            "SELECT `table`,sum(rows) AS rows FROM system.parts "
            "WHERE database='hku_data' AND active=1 AND `table` IN ('min_k','min5_k') "
            "GROUP BY `table`")}
        for period, table in PERIODS.items():
            schema = db.rows("SELECT engine,create_table_query FROM system.tables "
                             f"WHERE database='hku_data' AND name='{table}'")
            columns = db.rows("SELECT name,type FROM system.columns "
                              f"WHERE database='hku_data' AND `table`='{table}' ORDER BY position")
            if (len(schema) != 1 or schema[0]['engine'] != 'MergeTree'
                    or [(col['name'], col['type']) for col in columns] != COLUMNS
                    or 'PARTITION BY (market, toYear(date) - (toYear(date) % 10))'
                    not in schema[0]['create_table_query']
                    or 'ORDER BY (market, code, date)' not in schema[0]['create_table_query']):
                raise ValueError('Official minute table definition changed: ' + table)
            mutations = int(db.rows('SELECT count() AS n FROM system.mutations '
                                    f"WHERE database='hku_data' AND `table`='{table}' "
                                    'AND NOT is_done')[0]['n'])
            if mutations:
                raise ValueError('Pending minute target mutation: ' + table)
            dates, receipt_rows = receipt_totals(period)
            if dates != source_days:
                raise ValueError('Minute completion dates differ from published QMT daily dates: ' + period)
            combined_rows = receipt_rows + INDEX_ROWS[period]
            if parts.get(table, 0) != combined_rows:
                raise ValueError('Active target part rows differ from verified receipts: ' + period)
            report['by_period'][period] = dict(table=table, verified_days=len(dates),
                                               receipt_rows=receipt_rows,
                                               stock_rows=receipt_rows,
                                               index_rows=INDEX_ROWS[period],
                                               combined_rows=combined_rows,
                                               active_part_rows=parts[table])
            report['current_period'] = period
            durable_json(output / 'report.json', report)
            target = db.rows(f'SELECT count() AS rows,min(date) AS first,max(date) AS last '
                             f'FROM hku_data.{table}', target_scan=True)[0]
            if (int(target['rows']) != combined_rows
                    or target['first'][:10] < FIRST.isoformat()
                    or target['last'][:10] > LAST.isoformat()):
                raise ValueError('Target row count or time cutoff differs: ' + period)
            report['by_period'][period]['target_scan'] = target
            durable_json(output / 'report.json', report)
        report.update(status='MINUTE_COMPLETION_VERIFIED_NO_WRITES',
                      stock_rows=sum(item['stock_rows'] for item in report['by_period'].values()),
                      index_rows=sum(item['index_rows'] for item in report['by_period'].values()),
                      total_rows=sum(item['combined_rows'] for item in report['by_period'].values()),
                      current_period=None,
                      limitations='Stock receipt and combined target count/time audit; index full hashes are checked by the final migration audit.')
    except Exception as exc:
        report.update(status='AUDIT_STOPPED_NO_WRITES', error=str(exc))
        raise
    finally:
        report['elapsed_seconds'] = round(time.monotonic() - started, 1)
        durable_json(output / 'report.json', report)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
