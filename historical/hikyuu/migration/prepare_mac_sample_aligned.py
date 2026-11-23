"""Align audited Mac sample volume to the explicit client-lots trial contract.

No production writes. This does not establish units for other assets/periods.
"""
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import tempfile
import sys
import unittest

from test_qmt_isolated import BASE, SAMPLE, HASHES, validate_candidate


def encode_mac(period, raw, qmt):
    if period not in ('1d', '5m'):
        raise ValueError('Period has not been audited')
    result = {key: qmt[key] for key in ('market', 'code', 'date')}
    for target, source in [('open', 'openPrice'), ('high', 'highPrice'),
                           ('low', 'lowPrice'), ('close', 'closePrice')]:
        value = raw[source]
        if type(value) is not int or not 0 <= value < 2**32:
            raise ValueError('Invalid Mac price')
        result[target] = value
    for target, source, scale in [('amount', 'transAmount', 1000),
                                  ('volume', 'transCount', 1000 if period == '1d' else 10)]:
        value = raw[source]
        if type(value) is not int or value < 0 or value * scale >= 2**64:
            raise ValueError('Invalid Mac amount/volume')
        result[target] = value * scale
    return result


def main():
    report_dir = BASE / 'sample_units_x_svea0f'
    content = (report_dir / 'details.json').read_bytes()
    details = json.loads(content)
    expected = {}
    for period, table in [('1d', 'day_k'), ('5m', 'min5_k')]:
        rows = validate_candidate(table, (SAMPLE / (table + '-candidate.jsonl')).read_bytes())
        for row in rows:
            expected[(period, row['market'], row['code'], row['date'])] = row
    if len(details) != len(expected):
        raise ValueError('Unexpected evidence row count')
    seen, aligned, differences = set(), {'day_k': [], 'min5_k': []}, []
    from datetime import datetime
    from zoneinfo import ZoneInfo
    for detail in details:
        period = detail['period']
        code, market = detail['symbol'].split('.')
        epoch = int(detail['qmt']['epoch_seconds'])
        key = (period, market, code, epoch)
        if key in seen or key not in expected:
            raise ValueError('Duplicate or unexpected evidence key')
        seen.add(key)
        qmt = expected[key]
        if qmt['volume'] != int(detail['qmt']['volume']) * 1000:
            raise ValueError('Evidence disagrees with hashed QMT volume')
        raw = detail['mac']
        if raw is None:
            raise ValueError('Missing Mac sample')
        stamp = datetime.fromtimestamp(epoch, ZoneInfo('Asia/Shanghai')).strftime('%Y%m%d%H%M')
        if raw['datetime'] != int(stamp):
            raise ValueError('Mac/QMT timestamp mismatch')
        row = encode_mac(period, raw, qmt)
        table = 'day_k' if period == '1d' else 'min5_k'
        aligned[table].append(row)
        delta = {field: row[field] - qmt[field] for field in ('open', 'high', 'low', 'close', 'amount', 'volume')}
        differences.append(dict(period=period, market=market, code=code, date=epoch, mac_minus_qmt=delta))
    if seen != set(expected):
        raise ValueError('Missing evidence keys')
    out = Path(tempfile.mkdtemp(prefix='mac_aligned_trial_', dir=BASE))
    summaries = []
    for period, table in [('1d', 'day_k'), ('5m', 'min5_k')]:
        rows = aligned[table]
        data = ''.join(json.dumps(row) + '\n' for row in rows).encode()
        filename = table + '-mac-aligned-candidate.jsonl'
        (out / filename).write_bytes(data)
        selected = [r for r in differences if r['period'] == period]
        summaries.append(dict(period=period, rows=len(rows), file=filename,
            sha256=hashlib.sha256(data).hexdigest(),
            differing_rows_by_field={f: sum(r['mac_minus_qmt'][f] != 0 for r in selected)
                                    for f in ('open', 'high', 'low', 'close', 'amount', 'volume')},
            volume_difference_in_client_lots=sorted({str(Decimal(r['mac_minus_qmt']['volume']) / 1000) for r in selected})))
    report = dict(status='ALIGNED_SAMPLE_CANDIDATES_ONLY', client_volume_contract='lots (100 shares for these sample equities)',
        qmt_volume_scale=1000, mac_volume_scales={'1d': 1000, '5m': 10},
        evidence_sha256=hashlib.sha256(content).hexdigest(), qmt_candidate_hashes=HASHES,
        summaries=summaries, priority='QMT wins on every overlapping key; Mac candidates are comparison only',
        limitations='Three equities, one day. Not full-market unit approval. No data merged or database writes.',
        report_directory=str(out))
    (out / 'differences.json').write_text(json.dumps(differences, indent=2))
    (out / 'manifest.json').write_text(json.dumps(report, indent=2))
    print(json.dumps(report, ensure_ascii=False, indent=2))


class ConversionTests(unittest.TestCase):
    def setUp(self):
        self.raw = dict(openPrice=10000, highPrice=10000, lowPrice=10000, closePrice=10000,
                        transAmount=123, transCount=12300)
        self.qmt = dict(market='SH', code='600000', date=1788485700)

    def test_minute_shares_to_encoded_lots(self):
        self.assertEqual(encode_mac('5m', self.raw, self.qmt)['volume'], 123000)

    def test_day_lots(self):
        self.raw['transCount'] = 123
        self.assertEqual(encode_mac('1d', self.raw, self.qmt)['volume'], 123000)

    def test_fractional_lots_are_preserved(self):
        self.raw['transCount'] = 12345
        self.assertEqual(encode_mac('5m', self.raw, self.qmt)['volume'], 123450)

    def test_unsupported_period(self):
        with self.assertRaises(ValueError): encode_mac('1m', self.raw, self.qmt)

    def test_overflow(self):
        self.raw['transCount'] = 2**64
        with self.assertRaises(ValueError): encode_mac('5m', self.raw, self.qmt)


if __name__ == '__main__':
    if '--self-test' in sys.argv:
        unittest.main(argv=[sys.argv[0]])
    else:
        main()
