import unittest
from unittest.mock import Mock

from historical.hikyuu.ingest.preflight_daily_market_classes import compare, target_rows


class DailyPreflightTests(unittest.TestCase):
    def setUp(self):
        self.row = dict(market='SH',code='600519',date=1793690000,open=12000,high=13000,
                        low=11000,close=12500,amount=123456,volume=100000)

    def test_compare_detects_missing_conflicting_duplicates_and_target_only(self):
        second = dict(self.row, date=self.row['date']+60)
        extra = dict(self.row, date=self.row['date']+120)
        result = compare([self.row, second], [dict(self.row, close=12000), self.row, extra])
        self.assertEqual(result['missing_rows'], 1)
        self.assertEqual(result['conflicting_keys'], 1)
        self.assertEqual(result['duplicate_rows'], 1)
        self.assertEqual(result['target_only_keys'], 1)

    def test_same_encoded_row_is_identical(self):
        self.assertEqual(compare([self.row], [dict(self.row)])['identical_rows'], 1)

    def test_query_limits_target_to_symbol_and_candidate_range(self):
        db = Mock()
        db.rows.return_value = []
        target_rows(db, 'min_k', '600519.SH', [self.row])
        sql = db.rows.call_args.args[0]
        self.assertIn("market='SH' AND code='600519'", sql)
        self.assertIn('LIMIT 2001', sql)
        self.assertTrue(db.rows.call_args.kwargs['target_scan'])
        with self.assertRaises(ValueError):
            target_rows(db, 'min_k', '000001.SH', [self.row])


if __name__ == '__main__':
    unittest.main()
