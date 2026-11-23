"""Long-period readiness must distinguish no new closed bar from bad data."""
from unittest import mock
import unittest
import datetime as dt

from hikyuu_daily_incremental import (
    enabled_periods, expected_index_stamps, load_registry, tdx_closed_period_dates,
    tdx_dates_ready)
from hikyuu_daily_incremental import BOUNDARY, tdx_daily_dates
from run_hikyuu_daily_incremental import pending_source_dates


RELEASED = ['2026-10-12', '2026-10-13', '2026-10-14',
            '2026-10-15', '2026-10-16']


def bars_for(days):
    return [dict(zip(('year', 'month', 'day'), map(int, day.split('-'))))
            for day in days]


class October19API:
    def __init__(self):
        self.calls = []
        self.disconnected = False
        self.bars = {
            9: bars_for(RELEASED + ['2026-10-19']),
            5: bars_for(['2026-10-09', '2026-10-16', '2026-10-19']),
            6: bars_for(['2026-08-31', '2026-09-30', '2026-10-19']),
            10: bars_for(['2026-06-30', '2026-09-30', '2026-10-19']),
            11: bars_for(['2024-12-31', '2025-12-31', '2026-10-19']),
        }
        for name, category in (('1MIN', 8), ('5MIN', 0), ('15MIN', 1),
                               ('30MIN', 2), ('60MIN', 3)):
            self.bars[category] = [
                dict(year=2026, month=10, day=19,
                     hour=(stamp % 10000) // 100, minute=stamp % 100)
                for stamp in sorted(expected_index_stamps(name, '2026-10-19'))]

    def get_index_bars(self, category, market, code, offset, count):
        self.calls.append((category, market, code))
        bars = self.bars[category]
        end = max(0, len(bars) - offset)
        return bars[max(0, end - count):end]

    def disconnect(self):
        self.disconnected = True


class LongPeriodReadinessTests(unittest.TestCase):
    def test_long_outage_does_not_truncate_unpublished_closed_weeks(self):
        api = October19API()
        days = [(dt.date(2026, 10, 16) + dt.timedelta(weeks=index)).isoformat()
                for index in range(12)]
        api.bars[5] = bars_for(days)
        self.assertEqual(tdx_closed_period_dates(api, self.period('WEEK'), days[-1]), days)

    def test_daily_calendar_pages_past_800_observations(self):
        days = [(BOUNDARY + dt.timedelta(days=index)).isoformat()
                for index in range(810)]
        api = October19API()
        api.bars[9] = bars_for(days)
        self.assertEqual(tdx_daily_dates(api, days[-1]), days[1:])

    def periods(self):
        return enabled_periods(load_registry())

    def period(self, name):
        return next(period for period in self.periods() if period['name'] == name)

    def test_actual_source_probe_accepts_october_19_for_all_ten_periods(self):
        api = October19API()
        with mock.patch('run_hikyuu_daily_incremental.auth_and_db',
                        return_value=({}, object())), \
                mock.patch('run_hikyuu_daily_incremental.market_watermark',
                           return_value=({market: 20261016
                                          for market in ('BJ', 'SH', 'SZ')},
                                         20261016)), \
                mock.patch('audit_hikyuu_daily_release.accepted_daily_release',
                           return_value={'dates': RELEASED}), \
                mock.patch('run_hikyuu_daily_incremental.connect_tdx',
                           return_value=api):
            self.assertEqual(pending_source_dates('2026-10-19'), ['2026-10-19'])
        self.assertTrue(api.disconnected)
        self.assertEqual({category for category, _, _ in api.calls},
                         {9, 8, 0, 5, 6, 10, 11, 1, 2, 3})

    def test_no_new_month_quarter_or_year_is_a_valid_empty_candidate(self):
        for name in ('MONTH', 'QUARTER', 'YEAR'):
            with self.subTest(period=name):
                self.assertEqual(tdx_closed_period_dates(
                    October19API(), self.period(name), '2026-10-19'), [])

    def test_new_closed_period_is_selected_at_each_rollover(self):
        for name, through, closed in (
                ('WEEK', '2026-10-19', '2026-10-16'),
                ('MONTH', '2026-11-02', '2026-10-30'),
                ('QUARTER', '2027-01-04', '2026-12-31'),
                ('YEAR', '2027-01-04', '2026-12-31')):
            with self.subTest(period=name):
                api = October19API()
                period = self.period(name)
                api.bars[period['tdx_category']] = bars_for([closed, through])
                self.assertEqual(tdx_closed_period_dates(api, period, through),
                                 [closed])

    def test_source_without_any_closed_history_still_stops(self):
        api = October19API()
        api.bars[6] = bars_for(['2026-10-19'])
        with self.assertRaisesRegex(ValueError, 'no closed bar'):
            tdx_closed_period_dates(api, self.period('MONTH'), '2026-10-19')

    def test_cross_market_mismatch_before_incremental_boundary_still_stops(self):
        api = October19API()
        original = api.get_index_bars

        def mismatched(category, market, code, offset, count):
            if category == 11 and market == 2:
                return bars_for(['2024-12-31', '2026-10-19'])
            return original(category, market, code, offset, count)

        api.get_index_bars = mismatched
        with self.assertRaisesRegex(ValueError, 'boundaries differ'):
            tdx_closed_period_dates(api, self.period('YEAR'), '2026-10-19')

    def test_incomplete_intraday_session_is_not_ready(self):
        api = October19API()
        api.bars[1] = api.bars[1][:-1]
        self.assertFalse(tdx_dates_ready(api, ['2026-10-19'], self.periods()))


if __name__ == '__main__':
    unittest.main()
