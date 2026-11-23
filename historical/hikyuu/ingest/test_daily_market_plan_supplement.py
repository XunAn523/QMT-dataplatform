from datetime import datetime, timedelta, timezone
import hashlib
import unittest

from historical.hikyuu.ingest.daily_market_calendar import capture_calendar
from historical.hikyuu.ingest.daily_market_calendar_bundle import decode, encode
from historical.hikyuu.ingest.daily_market_plan_supplement import extend_plan, prepare
from historical.hikyuu.ingest.daily_market_run_plan import build_plan, canonical
from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS, PREVIOUS_HOLDINGS


def digest(payload):
    return hashlib.sha256(payload).hexdigest()


class API:
    def get_trading_calendar(self, *args):
        return ['20261106']

    def get_trading_dates(self, *args):
        return [int(datetime(2026, 11, 6, tzinfo=timezone(timedelta(hours=8))).timestamp()*1000)]


class SupplementTests(unittest.TestCase):
    def setUp(self):
        self.catalog = [dict(code=x[:6], market=x[-2:], type=11 if x.endswith('.BJ') else 1,
                             valid=1) for x in HOLDINGS]
        self.day = '2026-11-06'
        self.old = canonical(build_plan(self.catalog, self.day))
        self.new = canonical(build_plan(self.catalog + [
            dict(market='BJ', code='920085', type=11, valid=1)], self.day))
        evidence = capture_calendar(API(), self.day,
                                    datetime(2026, 11, 6, 15, 30,
                                             tzinfo=timezone(timedelta(hours=8))))
        self.calendar = encode(evidence, digest(self.old))

    def prepare(self, updated=None, calendar=None, listing_dates=None):
        updated = self.new if updated is None else updated
        calendar = self.calendar if calendar is None else calendar
        if listing_dates is None:
            listing_dates = {} if updated == self.old else {'920085.BJ':'2026-11-06'}
        return prepare(self.old, digest(self.old), updated, digest(updated),
                       calendar, digest(calendar), listing_dates)

    def test_new_listing_only_and_calendar_bound_to_updated_plan(self):
        result = self.prepare()
        self.assertEqual(result['symbols'], ['920085.BJ'])
        evidence = decode(result['calendar_payload'], result['calendar_sha256'],
                          digest(self.new), self.day)
        self.assertEqual(evidence['markets']['BJ']['status'], 'OPEN_CONFIRMED')
        self.assertFalse(result['production_writes'])
        self.assertFalse(result['historical_asof_verified'])
        from historical.hikyuu.ingest.run_daily_market_capture import ordered
        from historical.hikyuu.ingest.daily_market_run_plan import load_plan
        plan = load_plan(self.new, digest(self.new))
        self.assertEqual(ordered(plan, 'remaining', result['symbols']), ['920085.BJ'])

    def test_no_new_identity_is_noop(self):
        self.assertEqual(self.prepare(updated=self.old)['symbols'], [])

    def test_listing_after_trade_day_is_excluded(self):
        result = self.prepare(listing_dates={'920085.BJ':'2026-11-09'})
        self.assertEqual(result['symbols'], [])
        self.assertEqual(result['not_yet_listed'], ['920085.BJ'])

    def test_missing_listing_evidence_fails_closed(self):
        with self.assertRaisesRegex(ValueError, 'listing date'):
            self.prepare(listing_dates={})

    def test_extend_uses_only_verified_additions_and_keeps_frozen_universe(self):
        additions = [dict(market='BJ', code='920085', type=11, valid=1, startDate=20261106)]
        for holdings in (HOLDINGS, PREVIOUS_HOLDINGS):
            original = canonical(build_plan(self.catalog, self.day, holdings=holdings))
            payload, sha, dates = extend_plan(original, digest(original), additions)
            expected = canonical(build_plan(self.catalog + additions, self.day, holdings=holdings))
            self.assertEqual(payload, expected)
            self.assertEqual(sha, digest(expected))
        self.assertEqual(dates, {'920085.BJ':'2026-11-06'})
        self.assertEqual(extend_plan(self.old, digest(self.old), additions +
                                    [dict(market='BJ', code='920005', type=11,
                                          valid=1, startDate=20200101)])[2], dates)
        with self.assertRaisesRegex(ValueError, 'Duplicate'):
            extend_plan(self.old, digest(self.old), additions + additions)
        with self.assertRaisesRegex(ValueError, 'Invalid verified'):
            extend_plan(self.old, digest(self.old), [dict(additions[0], startDate=20260230)])

    def test_changed_existing_identity_and_other_trade_day_are_rejected(self):
        changed = [dict(row) for row in self.catalog]
        changed[0]['type'] = 8 if changed[0]['type'] != 8 else 1
        with self.assertRaisesRegex(ValueError, 'identities changed'):
            self.prepare(updated=canonical(build_plan(changed, self.day)))
        with self.assertRaisesRegex(ValueError, 'original trade day'):
            self.prepare(updated=canonical(build_plan(self.catalog, '2026-11-05')))

    def test_calendar_cannot_be_rebound_from_another_plan(self):
        from_other_plan = encode(decode(self.calendar, digest(self.calendar),
                                        digest(self.old), self.day), digest(self.new))
        with self.assertRaises(ValueError):
            self.prepare(calendar=from_other_plan)


if __name__ == '__main__':
    unittest.main()
