"""Read-only inventory of the unchanged official Hikyuu historical-finance table."""
import json
from pathlib import Path
import subprocess
import tempfile

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


def inventory(db):
    schema = db.rows("SELECT name,engine,create_table_query FROM system.tables "
                     "WHERE database='hku_base' AND name='historyfinance'")
    columns = db.rows("SELECT name,type,position FROM system.columns "
                      "WHERE database='hku_base' AND `table`='historyfinance' ORDER BY position")
    if len(schema) != 1 or not columns:
        raise ValueError('Official historical-finance table is missing')
    groups = db.rows(
        "SELECT file_date,count() AS rows,"
        "uniqExact(tuple(market,code,report_date)) AS unique_keys,"
        "min(report_date) AS first_report_date,max(report_date) AS last_report_date,"
        "min(length(`values`)) AS min_value_bytes,max(length(`values`)) AS max_value_bytes "
        "FROM hku_base.historyfinance GROUP BY file_date ORDER BY file_date")
    return dict(status='HISTORY_FINANCE_TARGET_INVENTORY_NO_WRITES',
                production_writes=False, schema=schema[0], columns=columns,
                file_dates=len(groups), target_rows=sum(row['rows'] for row in groups),
                duplicate_keys=sum(row['rows']-row['unique_keys'] for row in groups),
                by_file_date=groups)


def main():
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    report = inventory(MinuteDB(auth))
    root = BASE / 'official_history_target_inventory'
    root.mkdir(exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    report['report_directory'] = str(out)
    durable_json(out / 'report.json', report)
    brief = {key: report[key] for key in ('status', 'production_writes',
             'report_directory', 'schema', 'columns', 'file_dates',
             'target_rows', 'duplicate_keys')}
    print(json.dumps(brief, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
