"""Unit tests for the all-TDX index replacement workflow."""
import hashlib
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

import replace_index_klines_with_tdx as target


def bar(stamp, **changes):
    text = str(stamp)
    value = {
        'year': int(text[:4]), 'month': int(text[4:6]),
        'day': int(text[6:8]), 'hour': int(text[8:10]),
        'minute': int(text[10:12]), 'open': 10.0, 'high': 11.0,
        'low': 9.0, 'close': 10.5, 'amount': 100.0, 'vol': 20.0,
    }
    value.update(changes)
    return value


class API:
    def __init__(self, responses):
        self.responses = list(responses)

    def get_index_bars(self, *_args):
        return self.responses.pop(0)


class ReplacementTests(unittest.TestCase):
    def test_valid_bar_uses_official_hikyuu_encoding(self):
        row, issue, stamp = target.encode_official_bar(
            '1MIN', 'SH', '000001', bar(202610161500),
            target.dt.date(2026, 10, 16))
        self.assertEqual(stamp, 202610161500)
        self.assertIsNone(issue)
        self.assertEqual(row['open'], 10000)
        self.assertEqual(row['amount'], 100)
        self.assertEqual(row['volume'], 20000)
        self.assertEqual(len(target.encode_rowbinary(row, '1MIN')), 46)

    def test_only_1500_minute_close_range_is_retained(self):
        retained, issue, _ = target.encode_official_bar(
            '5MIN', 'BJ', '899050', bar(202610161500, close=11.1),
            target.dt.date(2026, 10, 16))
        self.assertIsNotNone(retained)
        self.assertEqual(issue, 'RETAINED_1500_CLOSE_RANGE')
        skipped, issue, _ = target.encode_official_bar(
            '5MIN', 'BJ', '899050', bar(202610161455, close=11.1),
            target.dt.date(2026, 10, 16))
        self.assertIsNone(skipped)
        self.assertEqual(issue, 'INVALID_CLOSE_RANGE')

    def test_future_and_invalid_tdx_rows_become_explicit_gaps(self):
        future, issue, _ = target.encode_official_bar(
            'DAY', 'SH', '000001', bar(202610170000),
            target.dt.date(2026, 10, 16))
        self.assertIsNone(future)
        self.assertIsNone(issue)
        older, issue, _ = target.encode_official_bar(
            'DAY', 'SH', '000001', bar(202403060000),
            target.dt.date(2026, 10, 16))
        self.assertIsNone(older)
        self.assertIsNone(issue)
        invalid, issue, _ = target.encode_official_bar(
            'DAY', 'SH', '000001', bar(202610160000, low=12.0),
            target.dt.date(2026, 10, 16))
        self.assertIsNone(invalid)
        self.assertEqual(issue, 'INVALID_BASE_OHLCV')

    def test_capture_sorts_pages_and_counts_retained_exception(self):
        rows = [bar(202610161459), bar(202610161500, close=11.1)]
        api = API([rows])
        with patch.object(target, 'current_api', return_value=api):
            result = target.fetch_identity_once(
                '1MIN', target.PERIODS['1MIN'], 'SH', '000001',
                target.dt.date(2026, 10, 16))
        self.assertEqual(result['response'], 'BARS')
        self.assertEqual(result['requests'], 1)
        self.assertEqual(len(result['rows']), 2)
        self.assertEqual(result['invalid'], {'RETAINED_1500_CLOSE_RANGE': 1})

    def test_duplicate_timestamp_is_rejected(self):
        api = API([[bar(202610161500), bar(202610161500)]])
        with patch.object(target, 'current_api', return_value=api):
            with self.assertRaisesRegex(target.SourceRequestError, 'unordered'):
                target.fetch_identity_once(
                    '1MIN', target.PERIODS['1MIN'], 'SH', '000001',
                    target.dt.date(2026, 10, 16))

    def test_batch_consolidation_matches_market_concatenation(self):
        with tempfile.TemporaryDirectory() as value:
            directory = Path(value)
            receipts = []
            expected = b''
            for index, code in enumerate(('000001', '000002')):
                content = bytes([index + 1]) * target.ROW_BYTES['DAY']
                name = 'sh' + code + '.rowbinary'
                (directory / name).write_bytes(content)
                expected += content
                receipts.append({
                    'period': 'DAY', 'market': 'SH', 'code': code,
                    'temp_file': name, 'rows': 1, 'bytes': len(content),
                })
            batches, markets, counts = target.consolidate_batches(
                'DAY', directory, receipts)
            self.assertEqual(counts['SH'], 2)
            self.assertEqual(markets['SH']['sha256'],
                             hashlib.sha256(expected).hexdigest())
            self.assertEqual(len(batches), 1)
            self.assertEqual((directory / batches[0]['file']).read_bytes(), expected)

    def test_cleanup_allowlist_excludes_factor_and_unknown_tables(self):
        self.assertFalse(any('factor' in name
                             for name in target.REVIEWED_CLEANUP_TABLES))
        self.assertTrue(all(name.startswith('hku_data.')
                            for name in target.REVIEWED_CLEANUP_TABLES))
        self.assertIn('hku_data.index_min1_stage_20261016',
                      target.REVIEWED_CLEANUP_TABLES)


if __name__ == '__main__':
    unittest.main()
