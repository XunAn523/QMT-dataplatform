"""Inventory exchange security metadata for planning, without touching market data."""
import collections
import datetime as dt
import hashlib
import json
from pathlib import Path
import re
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json

SQL = ("SELECT market,code,name,type,valid,startDate,endDate FROM hku_base.stock "
       "WHERE market IN ('SH','SZ','BJ') ORDER BY market,code")
PREFIX = {'SH': ('6',), 'SZ': ('00', '30'), 'BJ': ('4', '8', '92')}
BUCKETS = ('before_2020', '2020_to_20240306', 'after_20240306')


def classify(rows, today):
    """Provide provisional examples only; metadata is not proof of listing history."""
    keys = collections.Counter((r['market'], r['code']) for r in rows)
    groups = collections.Counter((r['market'], int(r['type']), int(r['valid'])) for r in rows)
    samples = collections.defaultdict(list)
    invalid_dates = 0
    for row in rows:
        market, code = row['market'], row['code']
        if (market not in PREFIX or not re.fullmatch(r'\d{6}', code)
                or not code.startswith(PREFIX[market]) or int(row['type']) not in (1, 8, 9, 11)
                or int(row['valid']) != 1 or keys[(market, code)] != 1):
            continue
        try:
            listed = dt.datetime.strptime(str(row['startDate']), '%Y%m%d').date()
        except (ValueError, TypeError):
            invalid_dates += 1
            continue
        if listed > today:
            continue
        bucket = ('before_2020' if listed < dt.date(2020, 1, 1) else
                  '2020_to_20240306' if listed <= dt.date(2024, 3, 6) else 'after_20240306')
        samples[(market, bucket)].append(row)
    candidates = []
    for market in ('SH', 'SZ', 'BJ'):
        for bucket in BUCKETS:
            choices = sorted(samples[(market, bucket)], key=lambda r: (r['startDate'], r['code']))
            if choices:
                r = choices[len(choices) // 2]
                candidates.append(dict(symbol=r['code'] + '.' + market, name=r['name'],
                                       recorded_start_date=r['startDate'], bucket=bucket,
                                       pool_size=len(choices)))
    return dict(groups=[dict(market=m, type=t, valid=v, count=n)
                        for (m, t, v), n in sorted(groups.items())],
                duplicate_keys=[dict(market=m, code=c, count=n)
                                for (m, c), n in sorted(keys.items()) if n > 1],
                invalid_candidate_dates=invalid_dates, sample_candidates=candidates)


def main():
    _, db = auth_and_db()
    rows = db.rows(SQL)
    if not rows:
        raise ValueError('Empty security directory; inventory is incomplete')
    canonical = sorted(rows, key=lambda r: json.dumps(r, sort_keys=True, ensure_ascii=False))
    digest = hashlib.sha256(json.dumps(canonical, sort_keys=True, ensure_ascii=False,
                           separators=(',', ':')).encode('utf-8')).hexdigest()
    result = classify(rows, dt.date.today())
    root = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance/market_scope_inventory'
    root.mkdir(parents=True, exist_ok=True)
    directory = Path(tempfile.mkdtemp(prefix='inventory_', dir=root))
    report = dict(status='MARKET_SCOPE_INVENTORY_NO_WRITES', production_writes=False,
                  market_data_read=False, rows=len(rows), canonical_sha256=digest,
                  **result, securities=canonical,
                  limitations=['Candidate stock filter is only for sample selection, not final universe',
                               'Listing dates, historical codes, suspensions and data coverage not verified'])
    durable_json(directory / 'report.json', report)
    print(json.dumps(dict(status=report['status'], production_writes=False,
                          securities=len(rows), groups=result['groups'],
                          duplicate_keys=len(result['duplicate_keys']),
                          invalid_candidate_dates=result['invalid_candidate_dates'],
                          sample_candidates=result['sample_candidates'],
                          report=str(directory / 'report.json')), ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
