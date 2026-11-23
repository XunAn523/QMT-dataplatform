"""An entirely absent minute session must not look like a completed trading day."""
import tempfile
from pathlib import Path
import unittest

from hikyuu_daily_incremental import capture_equity_period
from prepare_hikyuu_daily_incremental import validate_intraday_coverage


class IntradayCoverageTests(unittest.TestCase):
    def periods(self, *, day_rows=1, active=True, minute_rows=240):
        day = '2026-10-19'
        result = []
        for name in ('DAY', '1MIN', '5MIN', '15MIN', '30MIN', '60MIN'):
            row = dict(market='SH', code='600293', rows_by_day={
                day: day_rows if name == 'DAY' else minute_rows},
                active_days=[day] if active and name == 'DAY' else [])
            result.append(dict(name=name, source_dates=[day],
                               equity={'receipts': [row]}, index={'receipts': [row]}))
        return result

    def test_full_day_missing_minutes_blocks_all_five_periods(self):
        for kind in ('equity', 'index'):
            for name in ('1MIN', '5MIN', '15MIN', '30MIN', '60MIN'):
                with self.subTest(kind=kind, period=name):
                    periods = self.periods()
                    item = next(item for item in periods if item['name'] == name)
                    item[kind]['receipts'] = [dict(
                        market='SH', code='600293', rows_by_day={'2026-10-19': 0})]
                    with self.assertRaisesRegex(ValueError, name + '.*SH600293'):
                        validate_intraday_coverage(periods)

    def test_minutes_without_daily_bar_are_not_accepted(self):
        with self.assertRaisesRegex(ValueError, 'DAY.*SH600293'):
            validate_intraday_coverage(self.periods(day_rows=0, active=False))

    def test_empty_sources_and_zero_turnover_day_can_remain_empty(self):
        validate_intraday_coverage(self.periods(day_rows=0, active=False, minute_rows=0))
        validate_intraday_coverage(self.periods(day_rows=1, active=False, minute_rows=0))
        validate_intraday_coverage(self.periods())

    def test_real_collector_records_daily_activity_for_the_cross_check(self):
        bar = dict(year=2026, month=10, day=19, open=10, high=11,
                   low=9, close=10, amount=1000, vol=100)
        class API:
            def get_security_bars(self, *args):
                return [bar]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            result = capture_equity_period(
                API(), {'name': 'DAY', 'tdx_category': 9}, ['2026-10-19'],
                [('SH', '600293', 1)], Path(directory))
        self.assertEqual(result['receipts'][0]['rows_by_day'], {'2026-10-19': 1})
        self.assertEqual(result['receipts'][0]['active_days'], ['2026-10-19'])


if __name__ == '__main__':
    unittest.main()
