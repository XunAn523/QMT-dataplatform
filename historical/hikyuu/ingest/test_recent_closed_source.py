from datetime import datetime, timedelta, timezone
import json
from unittest.mock import Mock
import unittest

import pandas as pd

from historical.hikyuu.ingest.recent_closed_source import bundle_files, capture, expected_closed_periods
from historical.hikyuu.ingest.recent_market_calendar import capture as calendar_capture


ZONE = timezone(timedelta(hours=8))
AT = datetime(2026, 11, 6, 13, tzinfo=ZONE)
PLAN = dict(start='2026-10-06', end='2026-11-05', securities=[dict(symbol='600900.SH')])


def evidence():
    days = ['20261008', '20261009', '20261012', '20261013', '20261014', '20261015', '20261016',
            '20261019', '20261020', '20261021', '20261022', '20261023', '20261026', '20261027',
            '20261028', '20261029', '20261030', '20261102', '20261103', '20261104', '20261105']
    api = Mock()
    api.get_trading_calendar.return_value = days
    api.get_trading_dates.return_value = [int(datetime.strptime(day, '%Y%m%d').replace(tzinfo=ZONE).timestamp()*1000)
                                          for day in days]
    return calendar_capture(api, '2026-10-01', '2026-11-05', AT)


def qmt_source():
    api = Mock()
    labels = {'1w':['20261011', '20261018', '20261025', '20261101'], '1mon':['20261031']}
    def get(fields, codes, **kwargs):
        days = labels[kwargs['period']]
        rows = [dict(time=int(datetime.strptime(day, '%Y%m%d').replace(tzinfo=ZONE).timestamp()*1000),
                     open=10, high=10, low=10, close=10, volume=100, amount=1000) for day in days]
        return {codes[0]:pd.DataFrame(rows, index=days)}
    api.get_market_data_ex.side_effect = get
    return api


class RecentClosedSourceTests(unittest.TestCase):
    def test_only_finished_weeks_and_october_month_are_captured(self):
        targets = expected_closed_periods(PLAN, evidence(), '600900.SH', AT)
        self.assertEqual([x['end'] for x in targets['1w']],
                         ['2026-10-11', '2026-10-18', '2026-10-25', '2026-11-01'])
        self.assertEqual([x['end'] for x in targets['1mon']], ['2026-10-31'])
        self.assertFalse(targets['1q'])
        api = qmt_source()
        report, raw = capture(api, '600900.SH', PLAN, evidence(), AT)
        self.assertEqual(report['volume_policy'], 'SOURCE_UNCHANGED')
        self.assertFalse(report['historical_asof_verified'])
        self.assertEqual(api.download_history_data.call_count, 1)
        self.assertEqual(api.get_market_data_ex.call_count, 2)
        self.assertEqual(len(bundle_files(report, raw)), 4)

    def test_unavailable_source_is_reviewed_and_never_fabricated(self):
        api = qmt_source()
        api.download_history_data.side_effect = RuntimeError('bad download')
        report, raw = capture(api, '600900.SH', PLAN, evidence(), AT)
        self.assertEqual(raw, {})
        self.assertEqual(report['periods'][0]['status'], 'DOWNLOAD_REQUIRES_REVIEW')
        self.assertEqual(api.get_market_data_ex.call_count, 0)

    def test_missing_early_calendar_coverage_is_not_assumed(self):
        calendar = evidence()
        calendar['start'] = '2026-10-06'
        with self.assertRaisesRegex(ValueError, 'does not cover'):
            expected_closed_periods(PLAN, calendar, '600900.SH', AT)

    def test_later_resume_does_not_retroactively_capture_periods_outside_calendar(self):
        later = datetime(2026, 11, 10, 13, tzinfo=ZONE)
        original = expected_closed_periods(PLAN, evidence(), '600900.SH', AT)
        resumed = expected_closed_periods(PLAN, evidence(), '600900.SH', later)
        self.assertEqual(original, resumed)


if __name__ == '__main__':
    unittest.main()
