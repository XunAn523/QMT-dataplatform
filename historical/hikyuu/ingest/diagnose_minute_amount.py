"""Read-only diagnostic of minute amount/volume timing, without modifying bars."""
import argparse
import csv
from collections import Counter
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path


def diagnose(rows, *, include_all=False):
    buckets = Counter()
    outliers = []
    matches = Counter()
    rounded_lot_compatible = 0
    for i, row in enumerate(rows):
        volume, amount = Decimal(row['volume']), Decimal(row['amount'])
        if volume <= 0 or amount <= 0:
            continue
        price = amount / (volume * 100)
        for lag in (-1, 0, 1):
            if 0 <= i + lag < len(rows):
                other = rows[i + lag]
                if Decimal(other['low']) <= price <= Decimal(other['high']):
                    matches[str(lag)] += 1
        if not Decimal(row['low']) <= price <= Decimal(row['high']):
            # This is an interval-consistency check, not proof that the source
            # actually rounds volume this way. Amount/price bounds share count.
            low, high = Decimal(row['low']), Decimal(row['high'])
            if low > 0 and high >= low:
                minimum_shares, maximum_shares = amount / high, amount / low
                if minimum_shares <= volume * 100 + 50 and maximum_shares >= volume * 100 - 50:
                    rounded_lot_compatible += 1
            buckets[row['source_index'][8:10]] += 1
            outliers.append(dict(time=row['source_index'], implied=str(price),
                low=row['low'], high=row['high'], volume=row['volume'], amount=row['amount']))
    result = dict(rows=len(rows), outliers=len(outliers), hours=dict(sorted(buckets.items())),
                outliers_compatible_with_nearest_lot=rounded_lot_compatible,
                fits_price_range_by_index_offset=dict(matches), examples=outliers[:5],
                limitation='Index offsets are diagnostic only; no inference or data correction.')
    if include_all:
        result['outlier_details'] = outliers
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sample', type=Path, required=True)
    parser.add_argument('--bundle-sha256', required=True)
    parser.add_argument('--require-nearest-lot-compatibility', action='store_true')
    args = parser.parse_args()
    payload = (args.sample / 'bundle.json').read_bytes()
    if hashlib.sha256(payload).hexdigest() != args.bundle_sha256:
        raise ValueError('Bundle hash mismatch')
    metadata = json.loads(payload)['files']['1m-raw.csv']
    raw = (args.sample / '1m-raw.csv').read_bytes()
    if len(raw) != metadata['bytes'] or hashlib.sha256(raw).hexdigest() != metadata['sha256']:
        raise ValueError('Raw file hash mismatch')
    result = diagnose(list(csv.DictReader(io.StringIO(raw.decode('utf-8-sig')))))
    print(json.dumps(result, ensure_ascii=False))
    if (args.require_nearest_lot_compatibility
            and result['outliers_compatible_with_nearest_lot'] != result['outliers']):
        raise SystemExit('Some amount/volume outliers require further source review; no import started')


if __name__ == '__main__':
    main()
