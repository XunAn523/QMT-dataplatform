import datetime as dt
import unittest
from unittest.mock import Mock
from historical.hikyuu.ingest.plan_holdings_minute import inventory, reverse_months, validate_symbols


class HoldingsInventoryTests(unittest.TestCase):
    def test_windows_reverse_without_gaps_including_leap_day(self):
        windows = list(reverse_months(dt.date(2024, 1, 15), dt.date(2024, 3, 6)))
        self.assertEqual(windows, [dict(start='2024-03-01', end='2024-03-06'),
            dict(start='2024-02-01', end='2024-02-29'), dict(start='2024-01-15', end='2024-01-31')])

    def test_rejects_duplicates_and_sql_injection(self):
        for symbols in ([], ['600000.SH', '600000.SH'], ["600000.SH' OR 1"]):
            with self.assertRaises(ValueError):
                validate_symbols(symbols)

    def test_inventory_is_read_only_and_no_false_completeness_claim(self):
        db = Mock()
        db.rows.side_effect = [[dict(rows=2, unique_dates=1, first='2024-03-07 09:30:00', last='2024-03-07 09:30:00')], []]
        report = inventory(db, ['600000.SH'], dt.date(2020, 1, 1), dt.date(2024, 3, 6))
        self.assertEqual(report['symbols'][0]['duplicate_rows'], 1)
        self.assertEqual(report['symbols'][0]['existing_days_in_range'], 0)
        self.assertFalse(report['production_writes'])
        self.assertEqual(report['reverse_month_windows'][0]['end'], '2024-03-06')
        self.assertTrue(all(c.kwargs['target_scan'] for c in db.rows.call_args_list))
        db.request.assert_not_called()

    def test_rejects_impossible_counts(self):
        db = Mock()
        db.rows.side_effect = [[dict(rows=1, unique_dates=2, first='', last='')], []]
        with self.assertRaises(ValueError):
            inventory(db, ['920060.BJ'], dt.date(2020, 1, 1), dt.date(2024, 3, 6))


if __name__ == '__main__':
    unittest.main()
