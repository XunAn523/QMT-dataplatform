from datetime import datetime, timedelta, timezone
import hashlib
import unittest
from unittest.mock import Mock

from historical.hikyuu.ingest import recent_market_plan as plan
from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS, PREVIOUS_HOLDINGS
from historical.hikyuu.ingest.recent_market_calendar import capture, encode


ZONE = timezone(timedelta(hours=8))


def calendar_payload():
    api = Mock()
    api.get_trading_calendar.return_value = ['20261028', '20261029']
    api.get_trading_dates.return_value = [
        int(datetime.strptime(day, '%Y%m%d').replace(tzinfo=ZONE).timestamp() * 1000)
        for day in ('20261028', '20261029')
    ]
    return encode(capture(api, '2026-10-06', '2026-11-05',
                          datetime(2026, 11, 6, 13, 0, tzinfo=ZONE)))


def entry(market, code, kind, valid=1):
    return dict(market=market, code=code, type=kind, valid=valid,
                startDate=19900101, endDate=99999999)


class RecentPlanTests(unittest.TestCase):
    def test_holdings_first_and_inactive_history_is_not_discarded(self):
        raw = calendar_payload()
        catalog = [entry(code[-2:], code[:6], 1) for code in HOLDINGS]
        catalog += [entry('SZ', '301139', 8, valid=0), entry('SH', '510300', 5), entry('BJ', '899050', 2)]
        sha = hashlib.sha256(raw).hexdigest()
        result = plan.build(catalog, raw, sha)
        self.assertEqual([row['symbol'] for row in result['securities'][:len(HOLDINGS)]], list(HOLDINGS))
        self.assertIn('301139.SZ', [item['symbol'] for item in result['securities']])
        self.assertEqual(result['symbol_day_tasks'], 2 * len(catalog))
        self.assertEqual(result['volume_policy'], 'SOURCE_UNCHANGED')
        self.assertFalse(result['catalog_coverage_verified'])
        encoded = plan.encode(result)
        self.assertEqual(plan.decode(encoded, hashlib.sha256(encoded).hexdigest(), raw), result)
        previous = plan.build(catalog, raw, sha, holdings=PREVIOUS_HOLDINGS)
        self.assertEqual(plan.decode(plan.encode(previous), plan.digest(previous), raw)['holdings'],
                         list(PREVIOUS_HOLDINGS))
        with self.assertRaisesRegex(ValueError, 'digest differs'):
            plan.decode(encoded, '0' * 64, raw)

    def test_duplicate_catalog_and_missing_holding_cannot_be_silently_skipped(self):
        raw = calendar_payload()
        sha = hashlib.sha256(raw).hexdigest()
        duplicate = [entry('SH', '600519', 1), entry('SH', '600519', 1)]
        with self.assertRaisesRegex(ValueError, 'Duplicate catalog'):
            plan.build(duplicate, raw, sha)
        with self.assertRaisesRegex(ValueError, 'holdings missing'):
            plan.build([entry('SZ', '000001', 1)], raw, sha)

    def test_scope_may_be_narrower_than_verified_calendar(self):
        raw = calendar_payload()
        sha = hashlib.sha256(raw).hexdigest()
        value = plan.build([entry('SH', '600519', 1)], raw, sha,
                           start='2026-10-29', end='2026-11-05', holdings=('600519.SH',))
        self.assertEqual(value['symbol_day_tasks'], 1)
        self.assertEqual(value['start'], '2026-10-29')
        with self.assertRaisesRegex(ValueError, 'outside verified calendar'):
            plan.build([entry('SH', '600519', 1)], raw, sha,
                       start='2026-10-01', end='2026-11-05')


if __name__ == '__main__':
    unittest.main()
