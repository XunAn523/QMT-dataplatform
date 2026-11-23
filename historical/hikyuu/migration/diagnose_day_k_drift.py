"""Diagnose unexpected live day_k growth without changing ClickHouse."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import tempfile
from urllib.error import HTTPError

from import_first_daily_batch import Database, durable_json
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


START = "2024-03-07 00:00:00"
END = "2026-10-10 00:00:00"

MARKET_TOTALS = f"""SELECT market,count() AS rows,
uniqExact(tuple(code,date)) AS unique_keys,uniqExact(code) AS identities,
min(date) AS first,max(date) AS last,
countIf(date<toDateTime('{START}')) AS before_window,
countIf(date>=toDateTime('{START}') AND date<toDateTime('{END}')) AS in_window,
uniqExactIf(tuple(code,date),date>=toDateTime('{START}') AND date<toDateTime('{END}')) AS in_window_unique_keys,
countIf(date>=toDateTime('{END}')) AS after_window
FROM hku_data.day_k GROUP BY market ORDER BY market"""

INDEX_SCOPE = f"""SELECT market,count() AS rows,
uniqExact(tuple(code,date)) AS unique_keys,uniqExact(code) AS identities,
min(date) AS first,max(date) AS last,
countIf(date<toDateTime('{START}')) AS before_window,
countIf(date>=toDateTime('{START}') AND date<toDateTime('{END}')) AS in_window,
uniqExactIf(tuple(code,date),date>=toDateTime('{START}') AND date<toDateTime('{END}')) AS in_window_unique_keys,
countIf(date>=toDateTime('{END}')) AS after_window
FROM hku_data.day_k WHERE (market,code) IN
(SELECT market,code FROM hku_base.stock WHERE type=2)
GROUP BY market ORDER BY market"""

TOP_INDICES = f"""SELECT d.market,d.code,count() AS rows,
uniqExact(d.date) AS unique_dates,min(d.date) AS first,max(d.date) AS last,
countIf(d.date<toDateTime('{START}')) AS before_window,
countIf(d.date>=toDateTime('{START}') AND d.date<toDateTime('{END}')) AS in_window,
countIf(d.date>=toDateTime('{END}')) AS after_window
FROM hku_data.day_k AS d WHERE (d.market,d.code) IN
(SELECT market,code FROM hku_base.stock WHERE type=2)
GROUP BY d.market,d.code ORDER BY rows DESC,market,code LIMIT 20"""

PARTS = """SELECT partition,name,rows,min_time,max_time,modification_time
FROM system.parts WHERE database='hku_data' AND `table`='day_k' AND active=1
ORDER BY modification_time DESC LIMIT 20"""

MUTATIONS = """SELECT mutation_id,create_time,is_done,latest_fail_reason
FROM system.mutations WHERE database='hku_data' AND `table`='day_k'
AND NOT is_done ORDER BY create_time DESC LIMIT 3"""

RECENT_OPERATIONS = """SELECT query_kind,initial_user,count() AS requests,
sum(written_rows) AS written_rows,min(event_time) AS first,max(event_time) AS last
FROM system.query_log WHERE event_date=toDate('2026-10-15')
AND event_time>=toDateTime('2026-10-15 14:00:00')
AND event_time<toDateTime('2026-10-15 18:30:00') AND type='QueryFinish'
AND has(tables,'hku_data.day_k')
AND query_kind IN ('Insert','AsyncInsertFlush','Alter','Delete','Drop')
GROUP BY query_kind,initial_user ORDER BY first,query_kind,initial_user"""

RECENT_EVENTS = """SELECT event_time,query_id,initial_user,query_kind,written_rows
FROM system.query_log WHERE event_date=toDate('2026-10-15')
AND event_time>=toDateTime('2026-10-15 14:00:00')
AND event_time<toDateTime('2026-10-15 18:30:00') AND type='QueryFinish'
AND has(tables,'hku_data.day_k')
AND query_kind IN ('Insert','AsyncInsertFlush','Alter','Delete','Drop')
ORDER BY written_rows DESC,event_time DESC LIMIT 20"""


def safe_rows(db, sql):
    try:
        return {'rows': db.rows(sql)}
    except HTTPError as exc:
        body = exc.read().decode('utf-8', 'replace')
        return {'error': f'HTTP {exc.code}: {body}'[:1000]}
    except Exception as exc:
        return {'error': f'{type(exc).__name__}: {exc}'[:1000]}


def diagnose(db):
    report = {
        'status': 'DAY_K_DRIFT_DIAGNOSED_NO_WRITES',
        'production_writes': False,
        'captured_at_utc': datetime.now(timezone.utc).isoformat(),
        'classification': {
            'market_totals': safe_rows(db, MARKET_TOTALS),
            'index_scope': safe_rows(db, INDEX_SCOPE),
        },
        'top_indices': safe_rows(db, TOP_INDICES),
        'recent_parts': safe_rows(db, PARTS),
        'mutations': safe_rows(db, MUTATIONS),
        'recent_operations': safe_rows(db, RECENT_OPERATIONS),
        'recent_events': safe_rows(db, RECENT_EVENTS),
        'limitations': ('Query-log retention may omit the writer; active part modification times '
                        'can reflect merges. All database statements are SELECT queries.'),
    }
    if any('error' in item for item in report['classification'].values()):
        report['status'] = 'DAY_K_DRIFT_DIAGNOSIS_INCOMPLETE_NO_WRITES'
    return report


def summary(report):
    result = {name: report[name] for name in ('status', 'production_writes')}
    result['classification'] = report['classification']
    result['recent_operations'] = report['recent_operations']
    events = report['recent_events']
    result['recent_event_examples'] = ({'rows': events['rows'][:3]}
                                       if 'rows' in events else events)
    parts = report['recent_parts']
    result['recent_part_examples'] = ({'rows': parts['rows'][:3]}
                                      if 'rows' in parts else parts)
    result['top_index_examples'] = report['top_indices'].get('rows', [])[:3]
    if 'error' in report['top_indices']:
        result['top_indices_error'] = report['top_indices']['error']
    result['mutations'] = report['mutations']
    return result


def main():
    if os.environ.get('SUDO_USER') != 'chenhao':
        raise ValueError('Run through sudo from the chenhao login')
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    report = diagnose(Database(auth))
    parent = BASE / 'day_k_drift_diagnosis'
    parent.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=parent))
    report['report_directory'] = str(output)
    durable_json(output / 'report.json', report)
    output_summary = summary(report)
    output_summary['report_directory'] = str(output)
    print(json.dumps(output_summary, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
