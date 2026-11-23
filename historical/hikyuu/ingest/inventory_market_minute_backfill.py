"""Read-only frozen stock, ETF and index catalog with minute-month coverage."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json

START = '2022-01-01'
END = '2024-03-06'
KIND = {1: 'stock', 3: 'stock', 8: 'stock', 9: 'stock', 11: 'stock', 2: 'index', 5: 'etf'}
PREFERRED = ('510300.SH', '159915.SZ', '000001.SH', '399001.SZ', '899050.BJ')
CATALOG_SQL = ("SELECT market,code,name,type,valid,startDate,endDate FROM hku_base.stock "
               "WHERE market IN ('SH','SZ','BJ') ORDER BY market,code")
COVERAGE_SQL = ("SELECT market,code,groupArray(tuple(month,bars,first,last)) AS months FROM ("
    "SELECT toString(market) AS market,toString(code) AS code,toYYYYMM(date) AS month,"
    "count() AS bars,toString(min(date)) AS first,toString(max(date)) AS last "
    "FROM hku_data.min_k WHERE market IN ('SH','SZ','BJ') "
    "AND date>=toDateTime('2022-01-01 00:00:00') AND date<toDateTime('2024-03-07 00:00:00') "
    "GROUP BY market,code,month) GROUP BY market,code ORDER BY market,code")


def build_inventory(catalog, coverage):
    if not catalog:
        raise ValueError('Empty Hikyuu security catalog')
    counts = Counter((r['market'], r['code']) for r in catalog)
    duplicates = [list(key) for key, count in sorted(counts.items()) if count > 1]
    by_symbol = {}
    for item in coverage:
        key = (item['market'], item['code'])
        if key in by_symbol:
            raise ValueError('Duplicate coverage identity')
        months = []
        seen = set()
        for month, bars, first, last in item['months']:
            month, bars = int(month), int(bars)
            if month in seen or not 202201 <= month <= 202403 or not 1 <= month % 100 <= 12 or bars <= 0:
                raise ValueError('Invalid monthly coverage')
            seen.add(month)
            months.append(dict(month=month, bars=bars, first=first, last=last))
        by_symbol[key] = sorted(months, key=lambda x: x['month'], reverse=True)
    candidates, blocked = [], []
    for row in catalog:
        kind = KIND.get(int(row['type']))
        if kind is None:
            continue
        market, code = row['market'], row['code']
        symbol = code + '.' + market
        reason = ('DUPLICATE_IDENTITY' if counts[(market, code)] != 1 else
                  'INVALID_CODE' if not re.fullmatch(r'[0-9]{6}', code) else None)
        record = dict(symbol=symbol, name=row['name'], category=kind, type=int(row['type']),
                      valid=int(row['valid']), recorded_start=row['startDate'], recorded_end=row['endDate'],
                      months=by_symbol.get((market, code), []))
        if reason:
            blocked.append(dict(**record, reason=reason))
        else:
            candidates.append(record)
    candidate_keys = {(r['symbol'][-2:], r['symbol'][:6]) for r in candidates}
    orphan = [dict(market=m, code=c, months=len(months)) for (m, c), months in by_symbol.items()
              if (m, c) not in candidate_keys]
    return dict(candidates=candidates, blocked=blocked, duplicate_catalog_keys=duplicates,
                coverage_outside_candidates=orphan)


def main():
    started = time.monotonic()
    _, db = auth_and_db()
    if db.rows('SELECT timezone() AS timezone')[0]['timezone'] != 'Asia/Shanghai':
        raise ValueError('Unexpected ClickHouse timezone')
    catalog = db.rows(CATALOG_SQL)
    print('CATALOG_READ: {}'.format(len(catalog)), flush=True)
    print('COVERAGE_SCAN_STARTED: 2022-01-01..2024-03-06', flush=True)
    coverage = db.rows(COVERAGE_SQL, target_scan=True)
    result = build_inventory(catalog, coverage)
    catalog_payload = json.dumps(catalog, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
    candidates = result['candidates']
    groups = Counter((r['category'], r['symbol'][-2:], r['valid']) for r in candidates)
    summary = [dict(category=k[0], market=k[1], valid=k[2], securities=v,
                    with_minutes=sum(bool(r['months']) for r in candidates
                                     if (r['category'], r['symbol'][-2:], r['valid']) == k))
               for k, v in sorted(groups.items())]
    preferred = [next((dict(symbol=r['symbol'], name=r['name'], category=r['category'],
                            months_with_rows=len(r['months'])) for r in candidates if r['symbol'] == s),
                      dict(symbol=s, status='NOT_IN_CATALOG')) for s in PREFERRED]
    base = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance/market_minute_backfill_inventory'
    base.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='inventory_', dir=base)) / 'report.json'
    report = dict(status='MARKET_MINUTE_BACKFILL_INVENTORY_NO_WRITES', production_writes=False,
        period='1m', start=START, end=END, catalog_sha256=hashlib.sha256(catalog_payload).hexdigest(),
        catalog_rows=len(catalog), summary=summary, preferred_pilot_symbols=preferred,
        elapsed_seconds=round(time.monotonic()-started, 2), **result,
        limitations=['Recorded listing dates and valid flag are not used to discard historical securities',
                     'Month with rows is not proof of complete daily or intraday coverage',
                     'Counts do not check duplicate minute keys or source availability',
                     'Catalog types and symbol mappings require terminal/source verification',
                     'Concurrent database writes may change coverage during or after this scan'])
    durable_json(output, report)
    totals = [dict(category=kind, securities=sum(r['category'] == kind for r in candidates),
                   with_minutes=sum(r['category'] == kind and bool(r['months']) for r in candidates),
                   inactive=sum(r['category'] == kind and not r['valid'] for r in candidates))
              for kind in ('stock', 'etf', 'index')]
    print(json.dumps(dict(status=report['status'], production_writes=False,
        candidates=len(candidates), blocked=len(result['blocked']), categories=totals,
        preferred_pilot_symbols=preferred, elapsed_seconds=report['elapsed_seconds'],
        report=str(output)), ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
