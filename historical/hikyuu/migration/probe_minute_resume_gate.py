"""Read-only reproduction of the first-day gate before restarting minute imports."""
import json
import subprocess
from urllib.error import HTTPError

from import_first_minute_day import MinuteDB
from import_minute_range import FIRST
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


def main():
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    for period, expected in FIRST.items():
        receipt = BASE / 'minute_production' / period / '2024-03-07' / 'completed.json'
        if not receipt.is_file():
            raise ValueError('Missing first-day receipt: ' + period)
        saved = json.loads(receipt.read_text())
        table = 'min_k' if period == '1m' else 'min5_k'
        query = (f"SELECT count() AS rows FROM hku_data.{table} "
                 "WHERE date>=toDateTime('2024-03-07 00:00:00') "
                 "AND date<toDateTime('2024-03-08 00:00:00')")
        try:
            actual = db.rows(query,target_scan=True)[0]['rows']
        except HTTPError as exc:
            detail = exc.read().decode(errors='replace')[:4000]
            if auth['pwd']:
                detail = detail.replace(auth['pwd'], '[REDACTED]')
            print(json.dumps(dict(status='FIRST_DAY_GATE_HTTP_ERROR', period=period,
                expected_rows=expected, receipt_status=saved.get('status'),
                http_status=exc.code, clickhouse_error=detail,
                production_writes=False), ensure_ascii=False, indent=2))
            return
        print(json.dumps(dict(status='FIRST_DAY_GATE_READ', period=period,
            expected_rows=expected, receipt_status=saved.get('status'),
            actual_rows=actual, matches=int(actual)==expected,
            production_writes=False), ensure_ascii=False))


if __name__ == '__main__':
    main()
