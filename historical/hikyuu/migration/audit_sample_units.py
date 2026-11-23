"""Offline unit evidence for fixed QMT samples and matching Mac HDF5 rows.

Price-range tests assume amount is CNY and price is CNY/share; they provide
sample evidence, not an independent proof of either unit or full-market rules.
"""
import collections
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import sys

ROOT = Path('/data/projects/test_home/data-platform')
BASE = ROOT / 'artifacts/historical/hikyuu/migration_20240307'
SAMPLE = BASE / 'qmt_conversion_sample_i_3s6cmq'
HASHES = {'1d': '673023cdce8f9246e033721ad1abb373c9306c8996da48207782082e7061cac4',
          '5m': 'e736df5a80a87820f69e9b33992a76cfb2776de393ac3b14d70428b2e8f6829f'}


def price_evidence(row):
    amount, volume, low, high = (Decimal(str(row[k])) for k in ('amount', 'volume', 'low', 'high'))
    if not all(x.is_finite() for x in (amount, volume, low, high)) or min(amount, volume, low) < 0 or high < low:
        raise ValueError('Invalid numeric sample')
    if volume == 0 or amount == 0 or low == 0:
        return dict(status='NON_INFORMATIVE')
    prices = {str(scale): amount / (volume * scale) for scale in (1, 100)}
    return dict(status='EVALUATED', implied_prices={k: str(v) for k, v in prices.items()},
                strict_matches=[k for k, v in prices.items() if low <= v <= high],
                matches_with_1pct_tolerance=[k for k, v in prices.items()
                    if low * Decimal('.99') <= v <= high * Decimal('1.01')])


def main():
    import h5py
    out = Path(tempfile.mkdtemp(prefix='sample_units_', dir=BASE))
    results, summaries = [], []
    for period, folder, suffix in [('1d', 'merge_fixed_day', 'day'), ('5m', 'merge_fixed_5min', '5min')]:
        content = (SAMPLE / (period + '-source.jsonl')).read_bytes()
        if hashlib.sha256(content).hexdigest() != HASHES[period]:
            raise ValueError('Source hash mismatch: ' + period)
        source = [json.loads(line) for line in content.splitlines()]
        groups = collections.defaultdict(list)
        for row in source: groups[row['symbol']].append(row)
        for symbol, rows in groups.items():
            code, market = symbol.split('.')
            path = ROOT / 'data/hikyuu/history/prepared' / folder / (market.lower() + '_' + suffix + '.h5')
            node = '/data/' + market + code
            mac, issue = {}, None
            if not path.is_file():
                issue = 'FILE_MISSING'
            else:
                with h5py.File(path, 'r') as handle:
                    if node not in handle:
                        issue = 'NODE_MISSING'
                    else:
                        dataset = handle[node]
                        for start in range(0, len(dataset), 65536):
                            block = dataset[start:start + 65536]
                            selected = block[(block['datetime'] >= 202609040000) & (block['datetime'] < 202609050000)]
                            for item in selected:
                                stamp = int(item['datetime'])
                                if stamp in mac: raise ValueError('Duplicate Mac timestamp')
                                mac[stamp] = {k: int(item[k]) for k in dataset.dtype.names}
            counts = collections.Counter()
            for row in rows:
                stamp = int(row['bar_time'].replace('-', '').replace(':', '').replace(' ', '')[:12])
                evidence = price_evidence(row)
                counts['qmt_' + ','.join(evidence.get('strict_matches', []))] += 1
                other = mac.get(stamp)
                detail = dict(period=period, symbol=symbol, bar_time=row['bar_time'],
                              qmt=row, qmt_unit_evidence=evidence, mac=other)
                if other:
                    counts['mac_matched'] += 1
                    # HDF5 amount*0.1 gives client amount in ten-thousand CNY;
                    # hence this CNY hypothesis uses raw transAmount*1000.
                    detail['mac_unit_evidence'] = price_evidence(dict(
                        amount=Decimal(other['transAmount']) * 1000, volume=other['transCount'],
                        low=Decimal(other['lowPrice']) / 1000, high=Decimal(other['highPrice']) / 1000))
                    detail['mac_minus_qmt_volume'] = str(Decimal(other['transCount']) - Decimal(row['volume']))
                    detail['mac_to_qmt_volume_ratio'] = (str(Decimal(other['transCount']) / Decimal(row['volume']))
                                                       if Decimal(row['volume']) else None)
                else:
                    counts['mac_missing'] += 1
                results.append(detail)
            summary = dict(period=period, symbol=symbol, rows=len(rows), counts=dict(counts),
                           mac_path=str(path), mac_issue=issue,
                           examples=[r for r in results if r['period'] == period and r['symbol'] == symbol][:2])
            summaries.append(summary)
            print(json.dumps(summary, ensure_ascii=False), flush=True)
    report = dict(status='UNIT_EVIDENCE_ONLY_NO_WRITES', summaries=summaries,
                  assumptions='QMT amount=CNY, price=CNY/share; compare shares-per-volume-unit 1 versus 100. Tolerance is diagnostic only.',
                  limitations='Three equities, one date, two periods. Does not authorize all periods, asset classes or conversion multipliers.',
                  report_directory=str(out))
    (out / 'details.json').write_text(json.dumps(results, ensure_ascii=False, indent=2))
    (out / 'report.json').write_text(json.dumps(report, ensure_ascii=False, indent=2))
    print('Report:', out, '\nNo database connection, no source-file modifications.')


class UnitEvidenceTests(unittest.TestCase):
    def test_lots(self):
        self.assertEqual(price_evidence(dict(amount=10000, volume=10, low=9, high=11))['strict_matches'], ['100'])

    def test_shares(self):
        self.assertEqual(price_evidence(dict(amount=10000, volume=1000, low=9, high=11))['strict_matches'], ['1'])

    def test_zero_is_not_proof(self):
        self.assertEqual(price_evidence(dict(amount=0, volume=0, low=9, high=11))['status'], 'NON_INFORMATIVE')

    def test_inconsistent_is_not_accepted(self):
        self.assertEqual(price_evidence(dict(amount=500, volume=10, low=9, high=11))['strict_matches'], [])


if __name__ == '__main__':
    if '--self-test' in sys.argv:
        unittest.main(argv=[sys.argv[0]])
    else:
        main()
