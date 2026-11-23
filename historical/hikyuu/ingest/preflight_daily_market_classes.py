"""Read-only comparison of captured daily candidates with production tables."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import re
import sys
import tempfile

from historical.hikyuu.ingest.rehearse_daily_market_classes import SYMBOLS, load_bundle
from historical.hikyuu.ingest.rehearse_daily_periods import PERIOD_TABLE, prepare_candidates

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT/'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db

FIELDS = ('market','code','date','open','high','low','close','amount','volume')
NUMERIC = FIELDS[2:]


def compare(source, target):
    """Compare exact encoded values and retain duplicate-key evidence."""
    def normalize(row):
        if set(row) != set(FIELDS):
            raise ValueError('Unexpected row columns')
        normalized = dict(row)
        for field in NUMERIC:
            normalized[field] = int(row[field])
        return normalized
    source = [normalize(row) for row in source]
    target = [normalize(row) for row in target]
    key = lambda row: (row['market'], row['code'], row['date'])
    src = {key(row): row for row in source}
    if len(src) != len(source):
        raise ValueError('Duplicate source keys')
    counts = Counter(key(row) for row in target)
    duplicates = sum(count-1 for count in counts.values() if count > 1)
    dst = {key(row): row for row in target}
    missing = [k for k in src if k not in dst]
    identical = [k for k in src if k in dst and counts[k] == 1 and src[k] == dst[k]]
    conflicting = [k for k in src if k in dst and (counts[k] != 1 or src[k] != dst[k])]
    extra = [k for k in dst if k not in src]
    return dict(source_rows=len(source), target_rows=len(target), missing_rows=len(missing),
                identical_rows=len(identical), conflicting_keys=len(conflicting), duplicate_rows=duplicates,
                target_only_keys=len(extra), conflict_examples=[dict(zip(('market','code','date'), k))
                                                                for k in conflicting[:3]])


def target_rows(db, table, code, source):
    if table not in PERIOD_TABLE.values() or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', code):
        raise ValueError('Unexpected query target')
    if not source or len(source) > 1000:
        raise ValueError('Unexpected source size')
    number, market = code.split('.')
    if any(r['market'] != market or r['code'] != number for r in source):
        raise ValueError('Candidate identity differs')
    times = [r['date'] for r in source]
    if any(type(t) is not int or not 0 <= t < 2**32 for t in times):
        raise ValueError('Invalid candidate timestamp')
    sql = ("SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume "
           "FROM hku_data."+table+" WHERE market='"+market+"' AND code='"+number
           +"' AND date>=toDateTime("+str(min(times))+") AND date<=toDateTime("+str(max(times))+") "
           "ORDER BY date LIMIT 2001")
    rows = db.rows(sql, target_scan=table in ('min_k','min5_k'))
    if len(rows) > 2000:
        raise ValueError('Target range exceeds bounded comparison')
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sample', required=True, type=Path)
    parser.add_argument('--bundle-sha256', required=True)
    args = parser.parse_args()
    if os.name != 'posix' or os.geteuid() != 0:
        raise RuntimeError('Run on Linux via sudo')
    bundle = load_bundle(args.sample, args.bundle_sha256)
    _, db = auth_and_db()
    if db.rows('SELECT timezone() AS timezone')[0]['timezone'] != 'Asia/Shanghai':
        raise ValueError('Unexpected ClickHouse timezone')
    all_results = []
    for code in SYMBOLS:
        candidates, evidence = prepare_candidates(*bundle[code], code)
        results = []
        for table in PERIOD_TABLE.values():
            item = dict(code=code, table=table, source=evidence[table])
            if table in candidates:
                item['comparison'] = compare(candidates[table], target_rows(db, table, code, candidates[table]))
            results.append(item)
        all_results.extend(results)
        totals = Counter()
        for item in results:
            for key, value in item.get('comparison', {}).items():
                if isinstance(value, int): totals[key] += value
        print(json.dumps(dict(event='DAILY_PREFLIGHT_SYMBOL', code=code, periods=len(results), **totals),
                         ensure_ascii=True), flush=True)
    base = ROOT/'artifacts/historical/hikyuu/terminal_acceptance/daily_market_preflight'
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='preflight_',dir=base))
    result = dict(status='DAILY_MARKET_TARGET_COMPARISON_NO_WRITES', bundle_sha256=args.bundle_sha256,
                  production_writes=False, import_approved=False, volume_policy='SOURCE_UNCHANGED',
                  trading_calendar_verified=False, historical_asof_verified=False,
                  consistency='INDEPENDENT_POINT_IN_TIME_QUERIES_NOT_A_TRANSACTION', results=all_results)
    (out/'report.json').write_text(json.dumps(result, ensure_ascii=True, indent=2), encoding='utf-8')
    print(json.dumps(dict(status=result['status'], production_writes=False, import_approved=False,
                          report=str(out/'report.json'))), flush=True)


if __name__ == '__main__':
    main()
