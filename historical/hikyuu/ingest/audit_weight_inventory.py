"""Read-only weight inventory and stratified candidate selection; no acceptance claim."""
from collections import Counter
from datetime import datetime
import json
import math
import os
from pathlib import Path
import sys
import tempfile
import urllib.parse
import urllib.request

FIELDS = ('countAsGift', 'countForSell', 'priceForSell', 'bonus',
          'countOfIncreasement', 'totalCount', 'freeCount', 'suogu')
ACTION_FIELDS = ('bonus', 'countAsGift', 'countOfIncreasement', 'countForSell', 'suogu')
LABELS = ('cash', 'gift', 'increase', 'rights', 'consolidation_flag')


def classify(row):
    labels = [label for field, label in zip(ACTION_FIELDS, LABELS) if float(row[field]) != 0]
    if len(labels) > 1:
        labels.append('combined')
    return labels or ['capital_only']


def issues(row, stock, today):
    flags = []
    stamp = str(row['date'])
    try:
        parsed = datetime.strptime(stamp, '%Y%m%d')
        if len(stamp) != 8 or parsed.strftime('%Y%m%d') != stamp:
            raise ValueError()
    except ValueError:
        flags.append('invalid_date')
    if stamp.isdigit() and int(stamp) > today:
        flags.append('future_date_review')
    if stock is None:
        flags.append('missing_stock')
    for field in FIELDS:
        value = float(row[field])
        if not math.isfinite(value):
            flags.append('nonfinite_' + field)
        elif value < 0:
            flags.append('negative_' + field)
    if float(row['freeCount']) > float(row['totalCount']) and float(row['totalCount']) > 0:
        flags.append('free_exceeds_total_review')
    if float(row['countForSell']) == 0 and float(row['priceForSell']) != 0:
        flags.append('rights_price_without_quantity_review')
    return flags


def select_samples(pool, limit=30):
    selected, covered, symbols = [], set(), set()
    remaining = list(pool)
    while remaining and len(selected) < limit:
        options = [r for r in remaining if (r['market'], r['code']) not in symbols]
        if not options:
            break
        best = max(options, key=lambda r: (len(set(r['strata']) - covered),
                                          len(r['labels']), int(r['date'])))
        selected.append(best)
        covered.update(best['strata'])
        symbols.add((best['market'], best['code']))
        remaining.remove(best)
    return selected, covered


def stream_rows(auth, sql):
    if not sql.startswith('SELECT ') or ';' in sql:
        raise ValueError('Only single SELECT statements permitted')
    settings = dict(readonly=1, max_threads=2, max_execution_time=60,
                    max_memory_usage=536870912, max_rows_to_read=5000000,
                    max_result_rows=1000000, result_overflow_mode='throw')
    request = urllib.request.Request(auth['url'].rstrip('/') + '/?' + urllib.parse.urlencode(settings),
        data=(sql + ' FORMAT JSONEachRow').encode(),
        headers={'X-ClickHouse-User': auth['usr'], 'X-ClickHouse-Key': auth['pwd']})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(request, timeout=70) as response:
        for line in response:
            yield json.loads(line)


def main():
    if os.name != 'posix' or os.geteuid() != 0:
        raise RuntimeError('Run on Linux using sudo python3')
    repo = Path(__file__).resolve().parents[3]
    sys.path.insert(0, str(repo / 'historical/hikyuu/migration'))
    from hikyuu_clickhouse_auth import load_auth
    auth = load_auth()
    base = repo / 'artifacts/historical/hikyuu/terminal_acceptance'
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='weight_audit_', dir=base))
    report = {'status': 'STARTED', 'production_writes': False,
              'started': datetime.now().isoformat(),
              'limitations': ['Structural checks do not establish completeness or factual correctness.',
                             'No official announcement verification performed.',
                             'Gift/increase fields do not reliably identify historical share reform.',
                             'No full K-line scan; missing weights cannot be inferred from absence alone.',
                             'Sequential SELECTs are not a transactionally consistent snapshot.']}
    try:
        stocks = {}
        duplicate_stocks = 0
        for row in stream_rows(auth, 'SELECT market,code,name,type,valid,startDate,endDate FROM hku_base.stock'):
            key = row['market'], row['code']
            duplicate_stocks += key in stocks
            stocks[key] = row
        counts, strata_counts, anomalies = Counter(), Counter(), Counter()
        pools, keys, weighted_symbols = {}, set(), set()
        today = int(datetime.now().strftime('%Y%m%d'))
        total = 0
        query = 'SELECT market,code,date,' + ','.join(FIELDS) + ' FROM hku_base.stkweight ORDER BY market,code,date'
        with (out / 'anomalies.jsonl').open('w', encoding='utf-8') as log:
            for row in stream_rows(auth, query):
                total += 1
                key = row['market'], row['code'], row['date']
                symbol = key[:2]
                stock = stocks.get(symbol)
                flags = issues(row, stock, today)
                if key in keys:
                    flags.append('duplicate_weight_key')
                keys.add(key)
                weighted_symbols.add(symbol)
                for flag in flags:
                    anomalies[flag] += 1
                if flags:
                    log.write(json.dumps(dict(row=row, flags=flags), ensure_ascii=False) + '\n')
                labels = classify(row)
                counts.update(labels)
                if flags or row['market'] not in ('SH', 'SZ', 'BJ') or labels == ['capital_only']:
                    continue
                code = row['code']
                if not ((row['market'] == 'SH' and code.startswith('6')) or
                        (row['market'] == 'SZ' and code.startswith(('00', '30'))) or
                        (row['market'] == 'BJ' and code.startswith(('4', '8', '92')))):
                    continue
                year = int(str(row['date'])[:4])
                era = 'pre2005' if year < 2005 else '2005_2014' if year < 2015 else '2015_2019' if year < 2020 else '2020_plus'
                strata = [row['market'] + '/' + era + '/' + label for label in labels]
                candidate = dict(row, labels=labels, strata=strata, stock=stock)
                for stratum in strata:
                    strata_counts[stratum] += 1
                    # Keep first and last events per stratum, with distinct securities.
                    bucket = pools.setdefault(stratum, [])
                    if not bucket:
                        bucket.append(candidate)
                    elif bucket[0]['code'] != code:
                        bucket[1:] = [candidate]
                if total % 100000 == 0:
                    print('SCANNED_WEIGHT_ROWS:', total, flush=True)
        pool = {(r['market'], r['code'], r['date']): r for bucket in pools.values() for r in bucket}
        selected, covered = select_samples(pool.values())
        no_weight = [r for key, r in stocks.items() if key not in weighted_symbols]
        (out / 'stocks_without_weight.json').write_text(json.dumps(no_weight, ensure_ascii=False, indent=2), encoding='utf-8')
        (out / 'samples.json').write_text(json.dumps(selected, ensure_ascii=False, indent=2), encoding='utf-8')
        report.update(status='WEIGHT_AUDIT_RECORDED_NOT_ACCEPTED', weight_rows=total,
                      stock_rows=len(stocks), duplicate_stock_keys=duplicate_stocks,
                      weighted_symbols=len(weighted_symbols), stocks_without_weight=len(no_weight),
                      anomalies=dict(anomalies), event_counts=dict(counts), strata_counts=dict(strata_counts),
                      selected_symbols=len(selected), uncovered_strata=sorted(set(strata_counts) - covered))
    except Exception as exc:
        report.update(status='FAILED_PARTIAL_PRESERVED', error=str(exc).replace(auth['pwd'], '[REDACTED]')[:400])
    report['finished'] = datetime.now().isoformat()
    (out / 'report.json').write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    print('STATUS:', report['status'])
    for key in ('weight_rows', 'weighted_symbols', 'duplicate_stock_keys', 'stocks_without_weight', 'anomalies', 'event_counts', 'selected_symbols', 'uncovered_strata', 'error'):
        if key in report:
            print(key.upper() + ':', json.dumps(report[key], ensure_ascii=False))
    print('REPORT:', out / 'report.json')
    return 1 if 'error' in report else 0


if __name__ == '__main__':
    raise SystemExit(main())
