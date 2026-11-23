from datetime import datetime, timedelta, timezone
import unittest
from unittest.mock import Mock

from historical.hikyuu.ingest.daily_market_calendar import capture_calendar, valid_open


class DailyCalendarTests(unittest.TestCase):
    def setUp(self):
        self.zone=timezone(timedelta(hours=8))
        self.at=datetime(2026,11,4,16,tzinfo=self.zone)
        self.api=Mock()
        self.api.get_trading_calendar.return_value=['20261103','20261104']
        self.api.get_trading_dates.return_value=[int(datetime(2026,11,d,tzinfo=self.zone).timestamp()*1000)
                                                 for d in (3,4)]
    def test_three_markets_require_their_own_stable_evidence(self):
        evidence=capture_calendar(self.api,'2026-11-04',self.at)
        self.assertTrue(all(valid_open(evidence,market,'2026-11-04') for market in ('SH','SZ','BJ')))
        self.assertEqual(self.api.get_trading_calendar.call_count,4)
        self.assertEqual(self.api.get_trading_dates.call_count,2)
        self.assertFalse(valid_open(evidence,'BJ','2026-11-03'))
    def test_empty_or_missing_calendar_is_not_inferred_to_be_closed(self):
        self.api.get_trading_dates.return_value=[]
        evidence=capture_calendar(self.api,'2026-11-04',self.at)
        self.assertTrue(valid_open(evidence,'SH','2026-11-04'))
        self.assertFalse(valid_open(evidence,'BJ','2026-11-04'))
        self.assertEqual(evidence['markets']['BJ']['status'],'UNCONFIRMED')
    def test_unstable_or_bad_response_is_unconfirmed(self):
        self.api.get_trading_calendar.side_effect=[['20261103','20261104'],['20261103'],
                                                  ['20261104','20261104'],['20261104']]
        evidence=capture_calendar(self.api,'2026-11-04',self.at)
        self.assertFalse(valid_open(evidence,'SH','2026-11-04'))
        self.assertFalse(valid_open(evidence,'SZ','2026-11-04'))
        self.assertTrue(valid_open(evidence,'BJ','2026-11-04'))
    def test_capture_before_close_is_rejected(self):
        with self.assertRaisesRegex(ValueError,'close'):
            capture_calendar(self.api,'2026-11-04',self.at.replace(hour=14))
        self.api.get_trading_calendar.assert_not_called()


if __name__ == '__main__':
    unittest.main()
