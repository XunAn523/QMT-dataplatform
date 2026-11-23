"""Read-only classification of target current-finance rows beyond the pinned import."""
from collections import Counter
import json
from pathlib import Path
import subprocess
import tempfile

from audit_current_finance_target import pinned_rows, summarize_diff
from import_current_finance import TARGET_SQL
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


def profile(expected, actual, stocks):
    difference = summarize_diff(expected, actual)
    if difference['missing_keys'] or difference['changed_keys']:
        raise ValueError('Pinned current-finance rows missing or changed')
    source_keys = {(r['market'], r['code'], r['updated_date']) for r in expected}
    source_codes = {(r['market'], r['code']) for r in expected}
    directory = {(r['market'], r['code']): r for r in stocks}
    extra = [r for r in actual if (r['market'], r['code'], r['updated_date']) not in source_keys]
    by_market = Counter(r['market'] for r in extra)
    by_type = Counter((r['market'], directory.get((r['market'], r['code']), {}).get('type', 'NO_STOCK'))
                      for r in extra)
    by_date = Counter(r['updated_date'] for r in extra)
    unknown = [(r['market'], r['code'], r['updated_date']) for r in extra
               if (r['market'], r['code']) not in directory]
    same_codes = [(r['market'], r['code'], r['updated_date']) for r in extra
                  if (r['market'], r['code']) in source_codes]
    return dict(status='CURRENT_FINANCE_EXTRA_ROWS_PROFILED_NO_WRITES',
                production_writes=False, pinned_rows=len(expected), target_rows=len(actual),
                extra_rows=len(extra), extra_by_market=dict(sorted(by_market.items())),
                extra_by_market_type=[dict(market=market, type=type_, rows=count)
                                      for (market, type_), count in sorted(
                                          by_type.items(), key=lambda item: (item[0][0], str(item[0][1])))],
                extra_by_updated_date=[dict(updated_date=date, rows=count)
                                       for date, count in sorted(by_date.items())],
                extra_without_stock=len(unknown), extra_without_stock_examples=unknown[:10],
                extra_same_code_as_pinned=len(same_codes),
                extra_same_code_examples=same_codes[:10],
                extra_examples=[(r['market'], r['code'], r['updated_date']) for r in extra[:20]])


def main():
    expected = pinned_rows()
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    actual = db.rows(TARGET_SQL)
    stocks = db.rows('SELECT market,code,type,valid FROM hku_base.stock ORDER BY market,code')
    result = profile(expected, actual, stocks)
    root = BASE / 'current_finance_extra_profile'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    result['report_directory'] = str(output)
    durable_json(output / 'report.json', result)
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
