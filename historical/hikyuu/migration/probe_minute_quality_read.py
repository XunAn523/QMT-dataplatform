"""Read-only reproduction of the minute quality-row query at a stopped date."""
import argparse
import json
import subprocess
from urllib.error import HTTPError

from import_first_minute_day import MinuteDB, PERIODS, read_quality_rows, source, validated_day
from probe_qmt_920680 import READER


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--date', default='2024-07-26')
    parser.add_argument('--period', choices=PERIODS, default='5m')
    args = parser.parse_args()
    day = validated_day(args.date)
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    relation = source(PERIODS[args.period][0], day)
    try:
        rows = read_quality_rows(MinuteDB(auth), relation)
    except HTTPError as exc:
        detail = exc.read().decode(errors='replace')[:4000]
        if auth['pwd']:
            detail = detail.replace(auth['pwd'], '[REDACTED]')
        result = dict(status='QUALITY_READ_HTTP_ERROR', date=day, period=args.period,
                      http_status=exc.code, clickhouse_error=detail,
                      production_writes=False)
    else:
        result = dict(status='QUALITY_ROWS_READ', date=day, period=args.period,
                      rows=len(rows), runs=sorted({row['run_id'] for row in rows}),
                      production_writes=False)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
