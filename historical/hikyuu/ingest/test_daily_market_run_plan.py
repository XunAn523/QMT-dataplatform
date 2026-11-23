import hashlib
import unittest

from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS, PREVIOUS_HOLDINGS
from historical.hikyuu.ingest.daily_market_run_plan import build_plan, canonical, load_plan


class DailyRunPlanTests(unittest.TestCase):
    def catalog(self):
        rows=[dict(code=code[:6],market=code[-2:],type=11 if code.endswith('.BJ') else 1,valid=1)
              for code in HOLDINGS]
        rows += [dict(code='510300',market='SH',type=5,valid=1),
                 dict(code='000001',market='SH',type=2,valid=1),
                 dict(code='000002',market='SZ',type=1,valid=0)]
        return rows
    def test_active_holdings_first_plan_roundtrip(self):
        value=build_plan(self.catalog(),'2026-11-04')
        payload=canonical(value)
        self.assertEqual(load_plan(payload,hashlib.sha256(payload).hexdigest()),value)
        self.assertEqual(value['holdings'],list(HOLDINGS))
        self.assertEqual(len(value['securities']),len(HOLDINGS)+2)
        self.assertEqual(value['volume_policy'],'SOURCE_UNCHANGED')
        self.assertFalse(value['schedule_enabled'])
    def test_missing_holding_or_duplicate_are_not_silently_dropped(self):
        rows=self.catalog()
        with self.assertRaisesRegex(ValueError,'missing'): build_plan(rows[1:],'2026-11-04')
        with self.assertRaisesRegex(ValueError,'Duplicate'): build_plan(rows+[rows[0]],'2026-11-04')

    def test_load_preserves_the_previous_holdings_and_rejects_arbitrary_membership(self):
        value = build_plan(self.catalog(), '2026-11-04', holdings=PREVIOUS_HOLDINGS)
        payload = canonical(value)
        self.assertEqual(load_plan(payload, hashlib.sha256(payload).hexdigest()), value)
        self.assertNotIn('920018.BJ', value['holdings'])
        value['holdings'].append('510300.SH')
        payload = canonical(value)
        with self.assertRaisesRegex(ValueError, 'Unrecognized frozen holdings'):
            load_plan(payload, hashlib.sha256(payload).hexdigest())


if __name__ == '__main__':
    unittest.main()
