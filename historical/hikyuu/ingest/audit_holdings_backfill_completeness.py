"""Read-only final structural and daily-aggregate audit for the holdings backfill."""
from collections import Counter
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json

BASE = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance'
INPUT = BASE / 'holdings_minute_final_audit/database_diaj4cv5/report.json'
RECEIPTS = ROOT / 'artifacts/historical/hikyuu/migration_20240307/terminal-minute-chunks'
REFERENCES = ('000333.SZ', '000538.SZ', '000651.SZ', '000858.SZ',
              '002032.SZ', '600519.SH', '601088.SH', '601318.SH')
OPEN = {'600938.SH': '2022-04-21', '600941.SH': '2022-01-05',
        '688126.SH': '2020-04-20', '688798.SH': '2021-08-16', '688981.SH': '2020-07-16'}


def calendar_digest(days):
    ordered = sorted(days)
    return hashlib.sha256(('\n'.join(ordered) + '\n').encode('ascii')).hexdigest()


def coverage(report):
    if report.get('status') != 'HOLDINGS_MINUTE_DATABASE_SNAPSHOT_NO_WRITES':
        raise ValueError('Unexpected minute inventory')
    by_code = {row['symbol']: row for row in report['symbols']}
    if len(by_code) != 26 or any(code not in by_code for code in REFERENCES):
        raise ValueError('Unexpected holdings inventory')
    dates = {code: {row['day'] for row in by_code[code]['days']} for code in REFERENCES}
    reference = set.union(*dates.values())
    gaps = []
    for code, row in sorted(by_code.items()):
        observed = {d['day'] for d in row['days']}
        if not observed:
            continue
        start = OPEN.get(code, '2020-01-01')
        expected = {d for d in reference if d >= start}
        missing = sorted(expected - observed)
        extra = sorted(observed - expected)
        if missing or extra:
            gaps.append(dict(code=code, missing=missing, extra=extra))
    return dict(reference_days=len(reference), reference_sha256=calendar_digest(reference),
        references_same_days=all(days == reference for days in dates.values()), gaps=gaps,
        active_symbols=sorted(code for code, row in by_code.items() if row['days']))


def receipt_audit(directory, symbols):
    records, errors, seen = [], [], set()
    for file in directory.glob('*/completed.json'):
        try:
            row = json.loads(file.read_text(encoding='utf-8'))
            code, start, end = row['code'], row['start'], row['end']
            if code not in symbols or not ('20200101' <= start <= end <= '20240306'):
                continue
            key = (code, start, end)
            if (key in seen or row.get('status') != 'MINUTE_CHUNK_VERIFIED'
                    or not re.fullmatch(r'[0-9a-f]{64}', row.get('bundle_sha256', ''))
                    or row.get('source_rows') != row.get('inserted_rows', -1) + row.get('identical_rows', -1)):
                errors.append(str(file))
            seen.add(key)
            records.append(row)
        except (ValueError, KeyError, TypeError) as exc:
            errors.append(str(file) + ': ' + type(exc).__name__)
    missing_loss = sum(type(r.get('encoding_loss_rows')) is not int for r in records)
    missing_quality = sum(type(r.get('source_quality_outlier_rows')) is not int for r in records)
    return dict(receipts=len(records), invalid=errors, source_rows=sum(int(r['source_rows']) for r in records),
        inserted_rows=sum(int(r['inserted_rows']) for r in records),
        identical_rows=sum(int(r['identical_rows']) for r in records),
        encoding_loss_rows=sum(int(r['encoding_loss_rows']) for r in records if type(r.get('encoding_loss_rows')) is int),
        encoding_loss_counts_missing=missing_loss,
        quality_outlier_rows=sum(int(r['source_quality_outlier_rows']) for r in records if type(r.get('source_quality_outlier_rows')) is int),
        quality_counts_missing=missing_quality)


def compare_days(minutes, daily):
    by_day = {}
    for row in daily:
        by_day.setdefault(row['day'], []).append(row)
    result = dict(missing_daily=[], duplicate_daily=[], ohlc=[], volume=[], amount=[], label=[])
    for minute in minutes:
        day = minute['day']
        if (int(minute['n']) != 241 or int(minute['unique_times']) != 241
                or int(minute['unique_labels']) != 241 or int(minute['outside_labels']) != 0):
            result['label'].append(day)
        matches = by_day.get(day, [])
        if not matches:
            result['missing_daily'].append(day)
            continue
        if len(matches) != 1:
            result['duplicate_daily'].append(day)
            continue
        source = matches[0]
        price_diff = {k: int(minute['minute_' + k]) - int(source[k])
                      for k in ('open', 'high', 'low', 'close')
                      if int(minute['minute_' + k]) != int(source[k])}
        if price_diff:
            result['ohlc'].append(dict(day=day, delta=price_diff))
        if int(minute['minute_volume']) != int(source['volume']):
            delta = int(minute['minute_volume']) - int(source['volume'])
            denominator = int(source['volume'])
            ratio = float(abs(Decimal(delta) / Decimal(denominator))) if denominator else None
            result['volume'].append(dict(day=day, delta=delta, relative=ratio))
        if int(minute['minute_amount']) != int(source['amount']):
            delta = int(minute['minute_amount']) - int(source['amount'])
            denominator = int(source['amount'])
            ratio = float(abs(Decimal(delta) / Decimal(denominator))) if denominator else None
            result['amount'].append(dict(day=day, delta=delta, relative=ratio))
    return result


def audit_database(db, codes, progress=None):
    baseline = db.rows("SELECT formatDateTime(date,'%H:%i','Asia/Shanghai') AS label "
        "FROM hku_data.min_k WHERE market='SH' AND code='600519' "
        "AND date>=toDateTime('2024-03-06 00:00:00') AND date<toDateTime('2024-03-07 00:00:00') "
        "ORDER BY date", target_scan=True)
    labels = [row['label'] for row in baseline]
    if len(labels) != 241 or len(set(labels)) != 241 or any(not re.fullmatch(r'\d{2}:\d{2}', x) for x in labels):
        raise ValueError('Previously accepted 241-label baseline is invalid')
    label_expr = "formatDateTime(date,'%H:%i','Asia/Shanghai')"
    label_list = ','.join("'" + value + "'" for value in labels)
    results = []
    for index, symbol in enumerate(codes, 1):
        code, market = symbol.split('.')
        if not re.fullmatch(r'\d{6}', code) or market not in ('SH', 'SZ', 'BJ'):
            raise ValueError('Invalid code')
        where = ("market='" + market + "' AND code='" + code + "' "
            "AND date>=toDateTime('2020-01-01 00:00:00') AND date<toDateTime('2024-03-07 00:00:00')")
        minutes = db.rows("SELECT toString(toDate(date)) AS day,count() AS n,uniqExact(date) AS unique_times,"
            "uniqExact(" + label_expr + ") AS unique_labels,countIf(" + label_expr + " NOT IN (" + label_list + ")) AS outside_labels,"
            "argMin(open,date) AS minute_open,max(high) AS minute_high,min(low) AS minute_low,argMax(close,date) AS minute_close,"
            "sum(volume) AS minute_volume,sum(amount) AS minute_amount FROM hku_data.min_k WHERE " + where + " GROUP BY day ORDER BY day", target_scan=True)
        daily = db.rows("SELECT toString(toDate(date)) AS day,open,high,low,close,volume,amount "
            "FROM hku_data.day_k WHERE " + where + " ORDER BY day")
        results.append(dict(code=symbol, trading_days=len(minutes), **compare_days(minutes, daily)))
        if progress:
            progress(index, len(codes))
    return results


def main():
    report = json.loads(INPUT.read_text(encoding='utf-8'))
    audit = coverage(report)
    symbols = {row['symbol'] for row in report['symbols']}
    receipts = receipt_audit(RECEIPTS, symbols)
    _, db = auth_and_db()
    results = audit_database(db, audit['active_symbols'],
        lambda n, total: print(f'AUDIT_PROGRESS: {n}/{total}', flush=True) if n % 5 == 0 or n == total else None)
    totals = Counter()
    examples = {}
    worst = {'amount': None, 'volume': None}
    for row in results:
        for key in ('missing_daily', 'duplicate_daily', 'ohlc', 'volume', 'amount', 'label'):
            totals[key] += len(row[key])
            if row[key] and key not in examples:
                examples[key] = dict(code=row['code'], item=row[key][0])
        for key in worst:
            for item in row[key]:
                if item['relative'] is not None and (worst[key] is None or item['relative'] > worst[key]['relative']):
                    worst[key] = dict(code=row['code'], **item)
    root = BASE / 'holdings_backfill_completion_audit'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='audit_', dir=root)) / 'report.json'
    result = dict(status='BACKFILL_COMPLETENESS_AUDIT_NO_WRITES', production_writes=False,
        coverage=audit, receipts=receipts, daily_comparison=dict(totals), examples=examples, worst_relative=worst,
        symbols=results, limitations=['Reference dates are holdings-derived; compare fingerprint with terminal calendar.',
        'Baseline time labels are a source convention, not a universal rule.',
        'Minute/day differences can reflect source aggregation or timestamp conventions; they require classification.',
        'Structural and aggregate checks cannot prove every field matches the exchange.'])
    durable_json(output, result)
    compact_receipts = dict(receipts, invalid=len(receipts['invalid']))
    print(json.dumps(dict(status=result['status'], production_writes=False,
        reference_days=audit['reference_days'], reference_sha256=audit['reference_sha256'],
        references_same_days=audit['references_same_days'], reference_gap_symbols=len(audit['gaps']),
        receipts=compact_receipts, daily_comparison=dict(totals), examples=examples, worst_relative=worst,
        report=str(output)), ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
