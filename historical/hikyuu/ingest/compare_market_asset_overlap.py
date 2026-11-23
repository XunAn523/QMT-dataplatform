"""Read-only comparison of pinned terminal samples with matching existing bars."""
from datetime import datetime, timedelta
from decimal import Decimal
import json
from pathlib import Path
import statistics
import sys
import tempfile

from historical.hikyuu.ingest.verify_terminal_isolated import load_bundle
from historical.hikyuu.ingest.preflight_terminal_minute import normalize_target

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json

DELIVERY = Path('/data/projects/test_home/deliveries/historical/hikyuu_terminal_samples')
SAMPLES = [
    ('510300.SH', '20240306', '73d28dce77fb45e6e91d7696158ef3e418ced3e6a82732ebf6c68a872f2de05b'),
    ('510300.SH', '20240307', '176564ddd7336902f877650ac5e4b22ad7509164ea0164ab448514007dec8fe8'),
    ('000001.SH', '20240306', 'c77b2dde53cff476de81cff4bee706c8da629d39e8d60780b4a8b84d1cd6d08e'),
    ('000001.SH', '20240307', 'cde04ecdbd53d9d8b6dc0ca8da93b3f696f31f6792cc5fdd51acbef8488125a3'),
    ('399001.SZ', '20240306', 'dd0094397f72ce3eb16fdba54179421a9d94ed711c2adb85be857ae729d27e9b'),
    ('399001.SZ', '20240307', '73c85d3d2731232984d512e83d141133f81bd90a757f0b650a26a7dd50f125a0'),
    ('899050.BJ', '20240306', '4fb335a01fe75aab6c38d7639adec15817db5ca9b386243e622f029e1fac5bf6'),
    ('899050.BJ', '20240307', '87fc890f6e647ebe88c18aa2ff0b6c445ec79b02cd5ff46968f40613d1d42058'),
]


def metrics(source, target):
    def index(rows):
        result = {}
        for row in rows:
            key = (row['market'], row['code'], int(row['date']))
            if key in result:
                raise ValueError('Duplicate market/code/time in source or target')
            result[key] = row
        return result
    a, b = index(source), index(target)
    common = sorted(a.keys() & b.keys())
    ratios, amounts, price_diffs = [], [], []
    for key in common:
        if int(a[key]['volume']) > 0 and int(b[key]['volume']) > 0:
            ratios.append(Decimal(int(a[key]['volume'])) / Decimal(int(b[key]['volume'])))
        if int(a[key]['amount']) > 0 and int(b[key]['amount']) > 0:
            amounts.append(Decimal(int(a[key]['amount'])) / Decimal(int(b[key]['amount'])))
        price_diffs.extend(abs(int(a[key][f]) - int(b[key][f])) for f in ('open','high','low','close'))
    return dict(source_rows=len(a), target_rows=len(b), common_keys=len(common),
        source_only=len(a.keys() - b.keys()), target_only=len(b.keys() - a.keys()),
        volume_positive_pairs=len(ratios),
        volume_ratio_median=round(float(statistics.median(ratios)), 6) if ratios else None,
        volume_ratio_near_1=sum(Decimal('0.99') <= x <= Decimal('1.01') for x in ratios),
        volume_ratio_near_100=sum(Decimal('99') <= x <= Decimal('101') for x in ratios),
        amount_ratio_median=round(float(statistics.median(amounts)), 6) if amounts else None,
        max_price_difference=round(max(price_diffs) / 1000, 3) if price_diffs else None)


def target_rows(db, table, symbol, day):
    if table not in ('day_k', 'min_k', 'min5_k'):
        raise ValueError('Unexpected table')
    code, market = symbol.split('.')
    date = datetime.strptime(day, '%Y%m%d')
    first, end = date.strftime('%Y-%m-%d'), (date + timedelta(days=1)).strftime('%Y-%m-%d')
    sql = ("SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume "
           "FROM hku_data." + table + " WHERE market='" + market + "' AND code='" + code + "'"
           " AND date>=toDateTime('" + first + " 00:00:00') AND date<toDateTime('" + end + " 00:00:00') ORDER BY date")
    return normalize_target(db.rows(sql, target_scan=table != 'day_k'))


def main():
    # Hash and re-convert all raw files before comparing any source values.
    prepared = []
    for code, day, digest in SAMPLES:
        folder = DELIVERY / ('sample_' + digest[:24])
        bundle, expected = load_bundle(folder, digest)
        if (bundle['code'], bundle['day'], set(expected)) != (code, day, {'day_k', 'min_k', 'min5_k'}):
            raise ValueError('Sample identity or periods changed')
        prepared.append((code, day, digest, expected))
    _, db = auth_and_db()
    if db.rows('SELECT timezone() AS timezone')[0]['timezone'] != 'Asia/Shanghai':
        raise ValueError('Unexpected database timezone')
    base = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance/market_asset_overlap'
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='compare_', dir=base))
    report = dict(status='READ_ONLY_COMPARISON_STARTED', production_writes=False, samples=[],
        limitations=['Ratios diagnose source differences and do not independently establish the correct unit',
                     'One-minute labels and source availability may differ',
                     'Volume and amount were not modified; no production bars were written'])
    durable_json(out / 'report.json', report)
    for code, day, digest, expected in prepared:
        periods = {table: metrics(expected[table], target_rows(db, table, code, day))
                   for table in ('day_k', 'min_k', 'min5_k')}
        daily_volume = sum(int(row['volume']) for row in expected['day_k'])
        source_totals = {table: sum(int(row['volume']) for row in expected[table])
                         for table in ('day_k', 'min_k', 'min5_k')}
        item = dict(code=code, day=day, bundle_sha256=digest, periods=periods,
                    source_volume_totals_match=(len(set(source_totals.values())) == 1),
                    source_volume_encoded=daily_volume)
        report['samples'].append(item)
        durable_json(out / 'report.json', report)
        print(json.dumps(dict(event='ASSET_OVERLAP', code=code, day=day,
            day_volume_ratio=periods['day_k']['volume_ratio_median'],
            day_amount_ratio=periods['day_k']['amount_ratio_median'],
            min1_common=periods['min_k']['common_keys'],
            min1_volume_pairs=periods['min_k']['volume_positive_pairs'],
            min1_volume_ratio=periods['min_k']['volume_ratio_median'],
            min1_volume_near_100=periods['min_k']['volume_ratio_near_100'],
            min5_common=periods['min5_k']['common_keys'],
            min5_volume_ratio=periods['min5_k']['volume_ratio_median']),
                         ensure_ascii=False), flush=True)
    report['status'] = 'ASSET_OVERLAP_COMPARISON_NO_WRITES'
    durable_json(out / 'report.json', report)
    print(json.dumps(dict(status=report['status'], samples=len(report['samples']),
                          production_writes=False, report=str(out / 'report.json'))), flush=True)


if __name__ == '__main__':
    main()
