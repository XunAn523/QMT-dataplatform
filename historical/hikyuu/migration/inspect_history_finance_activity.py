"""Read-only metadata about writers and parts of the historyfinance table."""
import argparse
import json
import subprocess
from urllib.error import HTTPError

from import_first_daily_batch import Database
from probe_qmt_920680 import READER


PARTS = ("SELECT name,rows,partition,modification_time FROM system.parts "
         "WHERE database='hku_base' AND `table`='historyfinance' AND active=1 "
         "ORDER BY modification_time DESC LIMIT 20")
MUTATIONS = ("SELECT mutation_id,create_time,is_done,command,latest_fail_reason "
             "FROM system.mutations WHERE database='hku_base' "
             "AND `table`='historyfinance' ORDER BY create_time DESC LIMIT 20")
LOG_COLUMNS = ("SELECT name,type FROM system.columns WHERE database='system' "
               "AND `table`='query_log' AND name IN "
               "('event_date','event_time','type','query_id','initial_user',"
               "'query_kind','tables','written_rows') ORDER BY name")
RECENT_WRITES = ("SELECT event_time,query_id,initial_user,query_kind,written_rows "
                 "FROM system.query_log WHERE event_date=toDate('2026-10-15') "
                 "AND event_time>=toDateTime('2026-10-15 10:40:00') "
                 "AND event_time<toDateTime('2026-10-15 10:50:00') "
                 "AND type='QueryFinish' "
                 "AND has(tables,'hku_base.historyfinance') "
                 "AND query_kind IN ('Insert','Alter','Delete') "
                 "ORDER BY event_time DESC LIMIT 30")
RECENT_OPERATIONS = ("SELECT query_kind,initial_user,count() AS requests,"
                     "sum(written_rows) AS written_rows,min(event_time) AS first,"
                     "max(event_time) AS last FROM system.query_log "
                     "WHERE event_date=toDate('2026-10-15') "
                     "AND event_time>=toDateTime('2026-10-15 10:30:00') "
                     "AND event_time<toDateTime('2026-10-15 10:50:00') "
                     "AND type='QueryFinish' "
                     "AND has(tables,'hku_base.historyfinance') "
                     "GROUP BY query_kind,initial_user ORDER BY query_kind,initial_user")
DROP_DETAILS = ("SELECT event_time,query_id,initial_user,"
                "substring(query,1,300) AS query_prefix "
                "FROM system.query_log WHERE event_date=toDate('2026-10-15') "
                "AND event_time>=toDateTime('2026-10-15 10:30:00') "
                "AND event_time<toDateTime('2026-10-15 10:50:00') "
                "AND type='QueryFinish' AND query_kind='Drop' "
                "AND has(tables,'hku_base.historyfinance') "
                "ORDER BY event_time DESC LIMIT 5")


def read(db, sql):
    try:
        return dict(rows=db.rows(sql))
    except HTTPError as exc:
        return dict(error=f'HTTP {exc.code}: ' + exc.read().decode('utf-8', 'replace')[:800])
    except Exception as exc:
        return dict(error=f'{type(exc).__name__}: {exc}')


def inspect(db):
    result = dict(status='HISTORY_FINANCE_ACTIVITY_READ_NO_WRITES',
                  production_writes=False, parts=read(db, PARTS),
                  mutations=read(db, MUTATIONS))
    result['query_log_columns'] = read(db, LOG_COLUMNS)
    columns = {row['name'] for row in result['query_log_columns'].get('rows', [])}
    needed = {'event_date','event_time','type','query_id','initial_user',
              'query_kind','tables','written_rows'}
    result['recent_writes'] = (read(db, RECENT_WRITES) if needed <= columns
                               else dict(error='Required query_log columns unavailable'))
    result['recent_operations'] = (read(db, RECENT_OPERATIONS) if needed <= columns
                                   else dict(error='Required query_log columns unavailable'))
    result['limitations'] = ('query_log retention and part merge times limit writer '
                             'attribution; no query text or credentials are printed.')
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--drop-detail', action='store_true')
    args = parser.parse_args()
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    db = Database(auth)
    report = (dict(status='HISTORY_FINANCE_DROP_DETAIL_NO_WRITES',
                   production_writes=False, drop_details=read(db, DROP_DETAILS))
              if args.drop_detail else inspect(db))
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
