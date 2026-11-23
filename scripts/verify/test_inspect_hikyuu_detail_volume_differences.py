import unittest
from decimal import Decimal
import json
from pathlib import Path
import tempfile
from unittest.mock import patch

import inspect_hikyuu_detail_volume_differences as inspect
from inspect_hikyuu_detail_volume_differences import volume_band


class VolumeBandTests(unittest.TestCase):
    def test_disjoint_boundaries(self):
        expected = [('10000', 'le_0.01pct'), ('10001', 'le_0.01pct'),
                    ('10010', 'le_0.1pct'), ('10100', 'le_1pct'),
                    ('10500', 'le_5pct'), ('10501', 'above_5pct'),
                    ('9500', 'le_5pct')]
        for total, band in expected:
            with self.subTest(total=total):
                self.assertEqual(volume_band(Decimal(total), Decimal('10000')), band)

    def test_zero_reference_is_not_accepted_as_zero_error(self):
        self.assertEqual(volume_band(Decimal('1'), Decimal('0')), 'nonpositive_day_volume')

    def test_pinned_screening_and_price_diagnostics(self):
        rows = [dict(identity='SH600000', dataset='TIMELINE', kind='EQUITY',
                     review_state='HELD_UNRESOLVED', review_blockers=[inspect.FLAG], source_files={'a': 'b'}),
                dict(identity='SH600000', dataset='TRANSACTION', kind='EQUITY',
                     review_state='READY_FOR_TARGET_RECHECK', review_blockers=[], source_files={'a': 'b'})]
        raw = b''.join((json.dumps(row) + '\n').encode() for row in rows)
        reference = dict(year=2026, month=10, day=27, open=10, high=10, low=10, close=10,
                         vol=10000, amount=10000)
        payload = dict(DAY_reference=[reference], TIMELINE=[dict(price=10, vol=10001)] * 1)
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            (folder / 'screening.jsonl').write_bytes(raw)
            (folder / 'report.json').write_text(json.dumps(dict(
                status='TDX_DETAIL_DAILY_SOURCE_SCREENED_NO_WRITES', day=20261027,
                source_plan_sha256='abc', screening_sha256=inspect.sha(raw))), encoding='utf-8')
            scope = {'SH600000': dict(kind='EQUITY', type=1)}
            with patch.object(inspect, 'capture_scope', return_value=scope), patch.object(
                    inspect, 'verify_receipt', return_value=({'files': {'a': 'b'}}, payload)):
                result = inspect.run(folder, folder, 20261027, 'abc')
            self.assertEqual(result['groups']['EQUITY:TIMELINE']['le_0.01pct'], 1)
            self.assertEqual(result['groups']['EQUITY:TIMELINE']['observed_four_prices_within_one_step'], 1)
            self.assertEqual(result['groups']['EQUITY:TIMELINE']['four_prices_and_le_0.01pct'], 1)
            self.assertEqual(result['examples']['EQUITY:TIMELINE'][0]['raw_ratio'], '1.0001')
            (folder / 'screening.jsonl').write_bytes(raw + b' ')
            with patch.object(inspect, 'capture_scope', return_value=scope):
                with self.assertRaisesRegex(ValueError, 'hash differs'):
                    inspect.run(folder, folder, 20261027, 'abc')


if __name__ == '__main__':
    unittest.main()
