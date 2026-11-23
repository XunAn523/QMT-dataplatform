from datetime import datetime, timedelta, timezone
import unittest
from unittest.mock import Mock

from historical.hikyuu.ingest.recent_market_calendar import capture
from historical.hikyuu.ingest.verify_recent_closed_period import verify


ZONE = timezone(timedelta(hours=8))
CODE = '600900.SH'


def record(day, price=100, amount=10, volume=1000):
    stamp = int(datetime.fromisoformat(day).replace(tzinfo=ZONE).timestamp())
    return dict(market='SH', code='600900', date=stamp, open=price, high=price,
                low=price, close=price, amount=amount, volume=volume)


def calendar_evidence():
    days = ['20261026', '20261027', '20261028', '20261029', '20261030']
    api = Mock()
    api.get_trading_calendar.return_value = days
    api.get_trading_dates.return_value = [int(datetime.strptime(d, '%Y%m%d').replace(tzinfo=ZONE).timestamp() * 1000)
                                          for d in days]
    return capture(api, '2026-10-26', '2026-11-01', datetime(2026, 11, 6, tzinfo=ZONE))


class ClosedPeriodTests(unittest.TestCase):
    def test_full_source_week_is_verified_without_dividing_volume(self):
        days = [record('2026-10-' + str(day)) for day in range(26, 31)]
        week = record('2026-11-01', amount=50, volume=5000)
        result = verify('week_k', CODE, '2026-10-30', days, week,
                        calendar_evidence(), datetime(2026, 11, 6, tzinfo=ZONE))
        self.assertTrue(result['closed_period_source_verified'])
        self.assertFalse(result['historical_asof_verified'])
        week['volume'] //= 100
        result = verify('week_k', CODE, '2026-10-30', days, week,
                        calendar_evidence(), datetime(2026, 11, 6, tzinfo=ZONE))
        self.assertFalse(result['closed_period_source_verified'])
        self.assertIn('volume', result['differences'])

    def test_missing_exchange_day_is_reviewed_not_interpreted_as_suspension(self):
        days = [record('2026-10-' + str(day)) for day in range(26, 30)]
        result = verify('week_k', CODE, '2026-10-30', days,
                        record('2026-11-01', amount=40, volume=4000),
                        calendar_evidence(), datetime(2026, 11, 6, tzinfo=ZONE))
        self.assertEqual(result['missing_days'], ['2026-10-30'])
        self.assertFalse(result['closed_period_source_verified'])

    def test_incomplete_calendar_and_open_period_cannot_authorize(self):
        calendar = calendar_evidence()
        calendar['start'] = '2026-10-27'
        with self.assertRaisesRegex(ValueError, 'outside range|entire closed period'):
            verify('week_k', CODE, '2026-10-30', [], record('2026-11-01'),
                   calendar, datetime(2026, 11, 6, tzinfo=ZONE))
        with self.assertRaisesRegex(ValueError, 'not yet closed'):
            verify('week_k', CODE, '2026-10-30', [], record('2026-11-01'),
                   calendar_evidence(), datetime(2026, 11, 1, tzinfo=ZONE))


if __name__ == '__main__':
    unittest.main()
