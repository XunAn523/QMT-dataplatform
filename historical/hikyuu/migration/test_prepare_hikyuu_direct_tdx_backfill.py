"""Tests for the read-only direct TDX additional-period capture."""
import datetime as dt
import unittest
from unittest.mock import patch

import prepare_hikyuu_direct_tdx_backfill as target


def bar(stamp, **changes):
    text = str(stamp)
    value = dict(
        year=int(text[:4]), month=int(text[4:6]), day=int(text[6:8]),
        hour=int(text[8:10]), minute=int(text[10:12]),
        open=10.0, high=11.0, low=9.0, close=10.5,
        amount=100.0, vol=20.0)
    value.update(changes)
    return value


class API:
    def __init__(self, bars):
        self.bars = bars

    def get_security_bars(self, *_args):
        value, self.bars = self.bars, []
        return value

    def get_index_bars(self, *_args):
        value, self.bars = self.bars, []
        return value


class DirectTdxBackfillTests(unittest.TestCase):
    def test_closed_period_boundaries_do_not_publish_partial_bars(self):
        through = dt.date(2026, 10, 16)
        self.assertFalse(target.selected_closed_period(
            'WEEK', dt.date(2024, 3, 8), through))
        self.assertTrue(target.selected_closed_period(
            'WEEK', dt.date(2024, 3, 15), through))
        self.assertTrue(target.selected_closed_period('WEEK', through, through))
        self.assertFalse(target.selected_closed_period(
            'MONTH', dt.date(2024, 3, 29), through))
        self.assertTrue(target.selected_closed_period(
            'MONTH', dt.date(2024, 4, 30), through))
        self.assertFalse(target.selected_closed_period(
            'MONTH', dt.date(2026, 10, 16), through))
        self.assertTrue(target.selected_closed_period(
            'QUARTER', dt.date(2024, 6, 28), through))
        self.assertFalse(target.selected_closed_period(
            'QUARTER', dt.date(2026, 10, 16), through))
        self.assertTrue(target.selected_closed_period(
            'YEAR', dt.date(2025, 12, 31), through))
        self.assertFalse(target.selected_closed_period(
            'YEAR', dt.date(2026, 10, 16), through))

    def test_long_period_timestamp_is_date_only(self):
        value = bar(202610161500)
        self.assertEqual(target.stamp_from_bar('WEEK', value), 202610160000)
        self.assertEqual(target.stamp_from_bar('15MIN', value), 202610161500)

    def test_tdx_relational_exception_is_retained_without_modification(self):
        row, issue, stamp = target.encode_source_bar(
            '15MIN', 'SH', '600000', bar(202610161500, close=11.1),
            dt.date(2026, 10, 16))
        self.assertIsNotNone(row)
        self.assertEqual(issue, 'CLOSE_ABOVE_HIGH')
        self.assertEqual(stamp, 202610161500)
        self.assertEqual(row['close'], 11100)

    def test_unencodable_source_row_is_explicit_gap(self):
        row, issue, _ = target.encode_source_bar(
            '15MIN', 'SH', '600000', bar(202610161500, close=float('nan')),
            dt.date(2026, 10, 16))
        self.assertIsNone(row)
        self.assertEqual(issue, 'UNENCODABLE_OHLCV')

    def test_fetch_uses_native_security_endpoint_and_sorts(self):
        api = API([bar(202610161445), bar(202610161500)])
        period = dict(name='15MIN', tdx_category=1)
        with patch.object(target, 'current_api', return_value=api):
            result = target.fetch_identity_once(
                period, 'SH', '600000', False, dt.date(2026, 10, 16))
        self.assertEqual(result['response'], 'BARS')
        self.assertEqual(result['first'], 202610161445)
        self.assertEqual(result['last'], 202610161500)
        self.assertEqual(len(result['rows']), 2)

    def test_direct_period_rowbinary_uses_string_layout(self):
        row, _, _ = target.encode_source_bar(
            '15MIN', 'SH', '600000', bar(202610161500),
            dt.date(2026, 10, 16))
        self.assertEqual(len(target.encode_rowbinary(row, '15MIN')), 46)

    def test_range_summary_separates_equity_and_index(self):
        rows = [
            dict(identity_class='equity', rows=2, first=202410010945,
                 last=202610161500, market='SH', code='600000'),
            dict(identity_class='equity', rows=0, first=None, last=None,
                 market='SZ', code='000001'),
            dict(identity_class='index', rows=1, first=202409200945,
                 last=202610161500, market='SH', code='000001'),
        ]
        self.assertEqual(target.range_summary(rows, 'equity'), dict(
            identities_with_rows=1, empty_identities=1,
            first_range=['2024-10-01 09:45', '2024-10-01 09:45'],
            last_range=['2026-10-16 15:00', '2026-10-16 15:00'],
            empty_examples=['SZ000001']))


if __name__ == '__main__':
    unittest.main()
