"""Read target file dates and recent insert query IDs after a foreign-row stop."""
import json
import subprocess

from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER


def main():
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    dates = db.rows('SELECT file_date,count() AS rows FROM hku_base.historyfinance '
                    'GROUP BY file_date ORDER BY file_date')
    report = dict(status='HISTORY_FINANCE_FOREIGN_ROW_PROBE_NO_WRITES',
                  production_writes=False, file_dates=len(dates),
                  target_rows=sum(item['rows'] for item in dates),
                  first_file_dates=dates[:12], last_file_dates=dates[-12:],
                  blocked_date=[item for item in dates if item['file_date'] == 19891231])
    try:
        report['recent_inserts'] = db.rows(
            "SELECT event_time,query_id,initial_user FROM system.query_log "
            "WHERE event_date>=today()-1 AND type='QueryFinish' AND query_kind='Insert' "
            "AND positionCaseInsensitive(query,'historyfinance')>0 "
            "ORDER BY event_time DESC LIMIT 30")
        report['query_log_note'] = 'Recent retained entries only; absence does not prove no other writer.'
    except Exception as exc:
        report['query_log_error'] = str(exc)
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
