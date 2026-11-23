import unittest

from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS
from historical.hikyuu.ingest.market_daily_schedule import PERIODS, make_plan, summarize_holdings


class MarketDailyScheduleTests(unittest.TestCase):
    def test_plan_prioritizes_fixed_holdings_and_keeps_source_unmodified(self):
        plan = make_plan('2026-11-03', ['000001.SH', *reversed(HOLDINGS)])
        self.assertEqual(plan['phases'][0]['symbols'], list(HOLDINGS))
        self.assertEqual(plan['phases'][1]['symbols'], ['000001.SH'])
        self.assertEqual(plan['holdings_missing'], [])
        self.assertEqual(len(plan['periods']), 12)
        self.assertEqual(plan['period_symbol_tasks'], (len(HOLDINGS) + 1) * 12)
        self.assertEqual(plan['volume_policy'], 'SOURCE_UNCHANGED')
        self.assertFalse(plan['schedule_enabled'])
        self.assertFalse(plan['production_writes'])
        self.assertTrue(all(item['acceptance'] == 'UNVERIFIED' for item in plan['periods']))

    def test_missing_holdings_and_incomplete_periods_never_look_verified(self):
        plan = make_plan('2026-11-03', [HOLDINGS[0]])
        result = summarize_holdings(plan, [dict(code=HOLDINGS[0], table='min_k', status='VERIFIED')])
        self.assertEqual(result['status'], 'HOLDINGS_INCOMPLETE')
        self.assertEqual(result['counts']['VERIFIED'], 1)
        self.assertEqual(result['counts']['PENDING'], 11)
        self.assertEqual(len(result['holdings_missing']), len(HOLDINGS) - 1)

    def test_verified_holdings_does_not_require_remaining_market(self):
        plan = make_plan('2026-11-03', [*HOLDINGS, '000001.SH'])
        results = [dict(code=code, table=table, status='VERIFIED') for code in HOLDINGS for table, _ in PERIODS]
        self.assertEqual(summarize_holdings(plan, results)['status'], 'HOLDINGS_VERIFIED')
        results[0]['status'] = 'EMPTY_UNRESOLVED'
        self.assertEqual(summarize_holdings(plan, results)['status'], 'HOLDINGS_INCOMPLETE')

    def test_duplicate_or_unexpected_results_are_rejected(self):
        plan = make_plan('2026-11-03', [HOLDINGS[0]])
        result = dict(code=HOLDINGS[0], table='min_k', status='VERIFIED')
        for values in ([result, result], [dict(result, table='bad')], [dict(result, status='UNKNOWN')]):
            with self.assertRaises(ValueError):
                summarize_holdings(plan, values)

    def test_plan_requires_valid_unambiguous_inputs(self):
        for day, universe in [('2026-13-03', []), ('20261103', []), ('2026-11-03', ['000001.SH']*2)]:
            with self.assertRaises(ValueError):
                make_plan(day, universe)


if __name__ == '__main__':
    unittest.main()
