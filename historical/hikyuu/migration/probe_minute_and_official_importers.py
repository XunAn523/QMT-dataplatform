"""Read-only production readiness for QMT minute migration and Hikyuu importers."""
import ast
import json
from pathlib import Path
import subprocess

from import_first_daily_batch import Database
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON

PERIODS=(('1m','min_k'),('5m','min5_k'))
OFFICIAL=('pytdx_to_clickhouse.py','pytdx_weight_to_clickhouse.py',
          'pytdx_finance_to_clickhouse.py','em_block_to_clickhouse.py')


def inventory(db,package):
    result={'status':'READ_ONLY_MINUTE_AND_OFFICIAL_IMPORTER_INVENTORY',
            'production_writes':False,'targets':{},'sources':{},'base':{},'official_modules':{}}
    result['server']=db.rows('SELECT version() AS version, timezone() AS timezone')[0]
    result['tables']=db.rows("SELECT database,name,engine,create_table_query FROM system.tables "
                              "WHERE (database='hku_data' AND name IN ('min_k','min5_k','day_k')) "
                              "OR (database='hku_base' AND name IN ('stock','stkweight','stkfinance','historyfinance','historyfinancefield')) "
                              "ORDER BY database,name")
    result['columns']=db.rows("SELECT database,`table`,name,type,position FROM system.columns "
                              "WHERE (database='hku_data' AND `table` IN ('min_k','min5_k')) "
                              "OR (database='hku_base' AND `table` IN ('stock','stkweight','stkfinance','historyfinance','historyfinancefield')) "
                              "ORDER BY database,`table`,position")
    for source,target in PERIODS:
        result['targets'][target]=db.rows(
            'SELECT count() AS rows, min(date) AS first, max(date) AS last FROM hku_data.'+target)[0]
        result['sources'][source]=db.rows(
            "SELECT count() AS rows,uniqExact(symbol) AS symbols,"
            "min(bar_time) AS first,max(bar_time) AS last,"
            "countIf(quality_status='valid') AS valid_rows "
            "FROM qmt_history_dev.qmt_kline_"+source+"_raw "
            "WHERE trade_date=toDate('2024-03-07') AND adjustment='none' "
            "AND run_id IN (SELECT run_id FROM qmt_history_dev.qmt_ingest_runs GROUP BY run_id "
            "HAVING argMax(state,tuple(state_version,recorded_at))='PUBLISHED')")[0]
    for name in ('stock','stkweight','stkfinance','historyfinance'):
        result['base'][name]=db.rows('SELECT count() AS rows FROM hku_base.'+name)[0]
    for filename in OFFICIAL:
        path=package/filename
        if not path.is_file():
            result['official_modules'][filename]={'present':False}
            continue
        tree=ast.parse(path.read_text(encoding='utf-8'))
        result['official_modules'][filename]={
            'present':True,
            'entrypoints':[node.name for node in tree.body
                           if isinstance(node,(ast.FunctionDef,ast.AsyncFunctionDef))
                           and ('import' in node.name or node.name=='main')],
        }
    return result


def main():
    auth=json.loads(subprocess.check_output(['sudo','-n','python3','-c',READER],text=True))
    package=Path(PYTHON).parent.parent/'lib/python3.12/site-packages/hikyuu/data'
    db=Database(auth)
    report=inventory(db,package)
    out=BASE/'minute_official_readiness_20261014.json'
    out.write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps(report,ensure_ascii=False,indent=2))
    print('Report:',out)


if __name__=='__main__': main()
