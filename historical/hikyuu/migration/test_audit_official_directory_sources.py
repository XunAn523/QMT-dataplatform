"""Source anomaly handling for the installed Hikyuu directory crawler."""
import math
import unittest

from audit_official_directory_sources import compare, normalize_records


class DirectorySourceTests(unittest.TestCase):
    def test_isolates_only_double_nan_stock_rows(self):
        rows, held = normalize_records('stock', 'SZ', [
            {'code': '000001', 'name': '平安银行'},
            {'code': math.nan, 'name': math.nan},
        ])
        self.assertEqual(rows, {('SZ', '000001'): '平安银行'})
        self.assertEqual(held, [{'index': 1, 'reason': 'SOURCE_CODE_AND_NAME_NAN'}])
        with self.assertRaisesRegex(ValueError, 'Invalid official stock identity'):
            normalize_records('stock', 'SZ', [{'code': math.nan, 'name': '证券'}])

    def test_name_conflict_is_separate_from_inactive_and_wrong_type(self):
        source = {('SH', '600000'): '浦发银行'}
        target = {('SH', '600000'): dict(
            market='SH', code='600000', name='XD浦发银行', type=1, valid=1)}
        result = compare('stock', source, target)
        self.assertEqual(result['conflicting_rows'], 1)
        self.assertEqual(result['name_conflicting_rows'], 1)
        self.assertEqual(result['inactive_target_rows'], 0)
        self.assertEqual(result['wrong_type_rows'], 0)


if __name__ == '__main__':
    unittest.main()
