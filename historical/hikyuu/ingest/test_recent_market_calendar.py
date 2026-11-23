from datetime import datetime, timedelta, timezone
import hashlib
import unittest
from unittest.mock import Mock

from historical.hikyuu.ingest.recent_market_calendar import capture, decode, encode


ZONE = timezone(timedelta(hours=8))
AT = datetime(2026, 11, 6, 13, 0, tzinfo=ZONE)


def api_for(days):
    api = Mock()
    api.get_trading_calendar.return_value = days
    api.get_trading_dates.return_value = [
        int(datetime.strptime(day, '%Y%m%d').replace(tzinfo=ZONE).timestamp() * 1000)
        for day in days
    ]
    return api


class RecentCalendarTests(unittest.TestCase):
    def test_three_exchange_stable_evidence_round_trips(self):
        api = api_for(['20261028', '20261029', '20261102'])
        value = capture(api, '2026-10-06', '2026-11-05', AT)
        self.assertEqual(value['markets']['BJ']['days'], ['2026-10-28', '2026-10-29', '2026-11-02'])
        raw = encode(value)
        self.assertEqual(decode(raw, hashlib.sha256(raw).hexdigest()), value)
        self.assertEqual(api.get_trading_calendar.call_count, 4)
        self.assertEqual(api.get_trading_dates.call_count, 2)

    def test_unstable_empty_or_duplicate_calendar_cannot_authorize_tasks(self):
        for values in ([], ['20261028', '20261028']):
            with self.subTest(values=values), self.assertRaises(ValueError):
                capture(api_for(values), '2026-10-06', '2026-11-05', AT)
        api = api_for(['20261028'])
        api.get_trading_calendar.side_effect = [['20261028'], ['20261029']]
        with self.assertRaisesRegex(ValueError, 'Unconfirmed'):
            capture(api, '2026-10-06', '2026-11-05', AT)

    def test_intraday_target_and_changed_digest_are_rejected(self):
        with self.assertRaisesRegex(ValueError, 'latest completed'):
            capture(api_for(['20261106']), '2026-10-06', '2026-11-06', AT)
        raw = encode(capture(api_for(['20261028']), '2026-10-06', '2026-11-05', AT))
        with self.assertRaisesRegex(ValueError, 'digest differs'):
            decode(raw, '0' * 64)


if __name__ == '__main__':
    unittest.main()
