"""Read-only inventory of the official stock directory and weight targets."""
import json
from pathlib import Path
import subprocess
import tempfile

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


def inventory(db):
    tables = db.rows(
        "SELECT name,engine,create_table_query FROM system.tables "
        "WHERE database='hku_base' AND name IN ('stock','stkweight') ORDER BY name")
    if {row['name'] for row in tables} != {'stock', 'stkweight'}:
        raise ValueError('Official directory or weight table is missing')
    columns = db.rows(
        "SELECT `table`,name,type,position FROM system.columns "
        "WHERE database='hku_base' AND `table` IN ('stock','stkweight') "
        "ORDER BY `table`,position")
    stocks = db.rows(
        'SELECT market,type,valid,count() AS rows '
        'FROM hku_base.stock GROUP BY market,type,valid ORDER BY market,type,valid')
    stock_keys = db.rows(
        'SELECT count() AS rows,uniqExact(tuple(market,code)) AS unique_keys '
        'FROM hku_base.stock')[0]
    weights = db.rows(
        'SELECT market,count() AS rows,uniqExact(tuple(code,date)) AS unique_keys,'
        'uniqExact(code) AS securities,min(date) AS first_date,max(date) AS last_date '
        'FROM hku_base.stkweight GROUP BY market ORDER BY market')
    benchmarks = db.rows(
        "SELECT market,code,name,type,valid,startDate,endDate FROM hku_base.stock "
        "WHERE (market,code) IN (('SH','000001'),('SH','000300'),"
        "('SZ','399001'),('BJ','899050')) ORDER BY market,code")
    pending = db.rows(
        "SELECT `table`,count() AS pending FROM system.mutations "
        "WHERE database='hku_base' AND `table` IN ('stock','stkweight') "
        "AND NOT is_done GROUP BY `table` ORDER BY `table`")
    return dict(status='DIRECTORY_WEIGHT_TARGET_INVENTORY_NO_WRITES',
                production_writes=False, tables=tables, columns=columns,
                stock_rows=int(stock_keys['rows']),
                stock_duplicate_keys=int(stock_keys['rows']) - int(stock_keys['unique_keys']),
                stock_by_market_type_valid=stocks, weight_by_market=weights,
                weight_rows=sum(int(row['rows']) for row in weights),
                weight_duplicate_keys=sum(int(row['rows']) - int(row['unique_keys'])
                                          for row in weights),
                benchmark_rows=benchmarks, pending_mutations=pending)


def main():
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    report = inventory(MinuteDB(auth))
    root = BASE / 'official_directory_weight_inventory'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    report['report_directory'] = str(output)
    durable_json(output / 'report.json', report)
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
