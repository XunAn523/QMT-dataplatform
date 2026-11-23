"""Read-only QMT daily equity import coverage and target count audit."""
import datetime as dt
import json
from pathlib import Path
import subprocess
import tempfile
import time

from import_first_daily_batch import Database, durable_json
from import_first_minute_day import PUBLISHED
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


FIRST = dt.date(2024, 3, 7)
LAST = dt.date(2026, 10, 9)
INDEX_ROWS = 352276
SOURCE_SCAN_LIMIT = 50000000


def receipt_totals(base):
    first = json.loads((base / 'first_daily_production_20240307/run_c_m9c_vw/report.json').read_text())
    if (first.get('status') != 'IMPORTED_AND_VERIFIED'
            or first.get('candidate_rows') != 5251 or first.get('client_rows') != 5251):
        raise ValueError('First daily completion receipt changed')
    result = {FIRST.isoformat(): 5251}
    for file in sorted((base / 'daily_production').glob('*/completed.json')):
        item = json.loads(file.read_text())
        day = item['date']
        date = dt.date.fromisoformat(day)
        if (date <= FIRST or date > LAST or file.parent.name != day or day in result
                or item['status'] not in ('IMPORTED_AND_VERIFIED', 'ALREADY_PRESENT_AND_VERIFIED')
                or item.get('held_rows') != 0
                or item.get('candidate_rows', 0) <= 0
                or item.get('source_rows') != item['candidate_rows']
                or item.get('client_rows') != item['candidate_rows']):
            raise ValueError('Invalid or duplicate daily completion receipt: ' + str(file))
        result[day] = item['candidate_rows']
    return result


def source_counts_query():
    return ('SELECT toString(trade_date) AS day,count() AS rows '
            'FROM qmt_history_dev.qmt_kline_1d_raw '
            f"WHERE trade_date BETWEEN toDate('{FIRST.isoformat()}') "
            f"AND toDate('{LAST.isoformat()}') AND adjustment='none' AND {PUBLISHED} "
            'GROUP BY trade_date ORDER BY trade_date')


def audit(db, base, *, source_scan_limit=None):
    receipts = receipt_totals(base)
    source_kwargs = ({} if source_scan_limit is None else
                     {'max_rows_to_read': source_scan_limit})
    source = {row['day']: int(row['rows'])
              for row in db.rows(source_counts_query(), **source_kwargs)}
    if (len(source) != 627 or min(source, default=None) != FIRST.isoformat()
            or max(source, default=None) != LAST.isoformat() or source != receipts):
        raise ValueError('Published QMT daily rows and completion receipts differ')
    schema = db.rows("SELECT engine,create_table_query FROM system.tables "
                     "WHERE database='hku_data' AND name='day_k'")
    columns = db.rows("SELECT name,type FROM system.columns WHERE database='hku_data' "
                      "AND `table`='day_k' ORDER BY position")
    if (len(schema) != 1 or schema[0]['engine'] != 'MergeTree'
            or 'PARTITION BY market' not in schema[0]['create_table_query']
            or 'ORDER BY (market, code, date)' not in schema[0]['create_table_query']
            or [row['name'] for row in columns] !=
            ['market','code','date','open','high','low','close','amount','volume']):
        raise ValueError('Official daily target definition changed')
    pending = db.rows("SELECT count() AS n FROM system.mutations WHERE database='hku_data' "
                      "AND `table`='day_k' AND NOT is_done")[0]['n']
    if int(pending):
        raise ValueError('Pending daily target mutation')
    parts = db.rows("SELECT sum(rows) AS rows FROM system.parts WHERE database='hku_data' "
                    "AND `table`='day_k' AND active=1")[0]['rows']
    target = db.rows('SELECT count() AS rows,min(date) AS first,max(date) AS last '
                     'FROM hku_data.day_k')[0]
    stock_rows = sum(receipts.values())
    combined_rows = stock_rows + INDEX_ROWS
    if (int(parts) != combined_rows or int(target['rows']) != combined_rows
            or target['first'][:10] != FIRST.isoformat()
            or target['last'][:10] != LAST.isoformat()):
        raise ValueError('Daily target count or date bounds differ from verified receipts')
    return dict(published_days=len(source), verified_days=len(receipts),
                receipt_rows=stock_rows, source_rows=sum(source.values()),
                stock_rows=stock_rows, index_rows=INDEX_ROWS,
                combined_rows=combined_rows,
                active_part_rows=int(parts), target_scan=target,
                limitations='Stock source/value and client checks came from per-day receipts; the separately accepted index rows are included in the combined target total.')


def main():
    started = time.monotonic()
    root = BASE / 'daily_completion_audit'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    report = dict(status='PRECHECK', production_writes=False, report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
        report.update(audit(Database(auth), BASE), status='DAILY_COMPLETION_VERIFIED_NO_WRITES')
    except Exception as exc:
        report.update(status='AUDIT_STOPPED_NO_WRITES', error=str(exc))
        raise
    finally:
        report['elapsed_seconds'] = round(time.monotonic() - started, 1)
        durable_json(output / 'report.json', report)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
