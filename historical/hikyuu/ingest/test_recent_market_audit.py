import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

from historical.hikyuu.ingest.audit_recent_market_continuity import add_breakdown, gather, may_start, reported_audit_inputs
from historical.hikyuu.ingest.recent_market_audit import classify_daily, classify_long, read_chunk


class RecentAuditTests(unittest.TestCase):
    def test_breakdown_preserves_dates_and_caps_examples(self):
        from collections import defaultdict
        result=defaultdict(dict)
        for i in range(8):
            add_breakdown(result,'day_k',dict(symbol=f'{i:06}.SZ',coverage=dict(days=[
                dict(day='2026-11-03',status='NO_DATABASE_ROWS_SOURCE_REQUIRED')],rows_on_unconfirmed_days=[])))
        day=result['day_k']['2026-11-03']
        self.assertEqual(day['counts']['NO_DATABASE_ROWS_SOURCE_REQUIRED'],8)
        self.assertEqual(len(day['examples']['NO_DATABASE_ROWS_SOURCE_REQUIRED']),5)

    def test_audit_waits_for_reference_and_market_services(self):
        from historical.hikyuu.ingest import audit_recent_market_continuity as module
        class FixedDateTime(datetime):
            @classmethod
            def now(cls,tz=None): return cls(2026,11,11,11,0,tzinfo=tz)
        states=['inactive','activating','inactive','inactive','inactive','inactive']
        with patch.object(module,'datetime',FixedDateTime), \
             patch.object(module.subprocess,'run',side_effect=[SimpleNamespace(returncode=0,stdout=s) for s in states]) as run, \
             patch.object(module.time,'sleep') as sleep:
            module.wait_for_daily()
        self.assertEqual(run.call_count,6)
        sleep.assert_called_once_with(15)

    def test_minute_rows_are_not_mistaken_for_a_proven_complete_day(self):
        days = ['2026-10-27', '2026-10-28', '2026-10-29']
        result = classify_daily(days, [
            dict(day='2026-10-27', rows=240, time_keys=240),
            dict(day='2026-10-29', rows=241, time_keys=240),
        ])
        self.assertEqual([row['status'] for row in result['days']], [
            'PRESENT_SOURCE_UNVERIFIED', 'NO_DATABASE_ROWS_SOURCE_REQUIRED', 'DUPLICATE_REQUIRES_REVIEW'])

    def test_same_week_friday_and_sunday_are_logical_duplicates(self):
        result = classify_long('week_k', ['2026-10-28', '2026-11-03'], [
            dict(day='2026-10-30', rows=1), dict(day='2026-11-01', rows=1),
        ], as_of='2026-11-05')
        self.assertEqual([row['status'] for row in result['periods']], [
            'DUPLICATE_PERIOD_REQUIRES_REVIEW', 'OPEN_PERIOD_CURRENT_SNAPSHOT_REQUIRED'])
        self.assertFalse(result['historical_asof_verified'])

    def test_low_minute_count_is_a_review_candidate_not_proof_of_a_gap(self):
        result = classify_daily(['2026-10-27', '2026-10-28'], [
            dict(day='2026-10-27', rows=240, time_keys=240),
            dict(day='2026-10-28', rows=239, time_keys=239),
        ], table='min_k')
        self.assertEqual([row['status'] for row in result['days']],
                         ['PRESENT_SOURCE_UNVERIFIED', 'LOW_ROW_COUNT_SOURCE_REVIEW'])

    def test_safe_query_bounds_and_symbol_restrictions(self):
        class DB:
            def rows(self, sql, **kwargs):
                self.sql, self.kwargs = sql, kwargs
                return [dict(code='600900', day='2026-10-28', rows=241, time_keys=241)]
        db = DB()
        result = read_chunk(db, 'min_k', 'SH', ['600900'], '2026-10-06', '2026-11-06')
        self.assertEqual(result['600900'][0]['rows'], 241)
        self.assertTrue(db.kwargs['target_scan'])
        self.assertIn("code IN ('600900')", db.sql)
        with self.assertRaises(ValueError):
            read_chunk(db, 'min_k', 'SH', ["600900'); DROP"], '2026-10-06', '2026-11-06')

    def test_inventory_yields_before_daily_and_during_active_daily(self):
        zone = timezone(timedelta(hours=8))
        self.assertTrue(may_start(datetime(2026, 11, 6, 14, 39, tzinfo=zone), 'inactive'))
        self.assertTrue(may_start(datetime(2026, 11, 6, 15, 19, tzinfo=zone), 'inactive'))
        self.assertFalse(may_start(datetime(2026, 11, 6, 15, 20, tzinfo=zone), 'inactive'))
        self.assertFalse(may_start(datetime(2026, 11, 6, 17, 59, tzinfo=zone), 'inactive'))
        self.assertTrue(may_start(datetime(2026, 11, 6, 18, 0, tzinfo=zone), 'inactive'))
        self.assertFalse(may_start(datetime(2026, 11, 6, 18, 0, tzinfo=zone), 'active'))
        self.assertFalse(may_start(datetime(2026, 11, 6, 19, 0, tzinfo=zone), 'active'))
        self.assertTrue(may_start(datetime(2026, 11, 6, 19, 0, tzinfo=zone), 'inactive'))
        with self.assertRaises(ValueError):
            may_start(datetime(2026, 11, 6, 19, 0), 'inactive')
        with self.assertRaises(ValueError):
            may_start(datetime(2026, 11, 6, 19, 0, tzinfo=zone), 'unknown')

    def test_reported_calendar_audit_cannot_be_used_as_execution_plan(self):
        catalog = [dict(market='SH', code='600900', type=1, valid=1, startDate=20031118, endDate=99999999),
                   dict(market='SZ', code='301139', type=8, valid=0, startDate=20220708, endDate=20261027)]
        plan, calendar = reported_audit_inputs(catalog)
        self.assertFalse(plan['executable'])
        self.assertEqual(plan['calendar_provenance'], 'USER_REPORTED_UNVERIFIED_FOR_WRITES')
        self.assertEqual(len(calendar['markets']['SH']['days']), 21)
        self.assertEqual(len(plan['securities']), 2)

    def test_reported_audit_gathers_actual_symbol_days_without_claiming_source(self):
        catalog = [dict(market='SH', code='600900', type=1, valid=1, startDate=20031118, endDate=99999999)]
        plan, calendar = reported_audit_inputs(catalog)
        class DB:
            def rows(self, sql, **kwargs):
                return [dict(code='600900', day='2026-10-27', rows=240, time_keys=240)]
        result = gather(DB(), plan, calendar, 'min_k', 'SH', plan['securities'])
        by_day = {entry['day']:entry for entry in result[0]['coverage']['days']}
        self.assertEqual(by_day['2026-10-27']['status'], 'PRESENT_SOURCE_UNVERIFIED')
        self.assertEqual(by_day['2026-10-28']['status'], 'NO_DATABASE_ROWS_SOURCE_REQUIRED')

    def test_inventory_separates_recorded_prelisting_days(self):
        catalog=[dict(market='SH',code='600900',type=1,valid=1,startDate=20261028,endDate=99999999)]
        plan,calendar=reported_audit_inputs(catalog)
        class DB:
            def rows(self,sql,**kwargs): return []
        item=gather(DB(),plan,calendar,'day_k','SH',plan['securities'])[0]
        days=[entry['day'] for entry in item['coverage']['days']]
        self.assertNotIn('2026-10-27',days)
        self.assertIn('2026-10-28',days)
        self.assertGreater(item['recorded_lifetime']['excluded_before_start'],0)


if __name__ == '__main__':
    unittest.main()
