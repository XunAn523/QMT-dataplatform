import unittest

from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS
from historical.hikyuu.ingest.run_daily_market_capture import ordered


class CaptureOrderingTests(unittest.TestCase):
    def test_holdings_are_delivered_before_other_securities(self):
        plan=dict(holdings=list(HOLDINGS),securities=[dict(symbol=code) for code in
                   sorted(list(HOLDINGS)+['000001.SH','510300.SH'])])
        self.assertEqual(ordered(plan,'holdings'),list(HOLDINGS))
        self.assertEqual(ordered(plan,'remaining'),['000001.SH','510300.SH'])
        self.assertEqual(ordered(plan,'all'),list(HOLDINGS)+['000001.SH','510300.SH'])

    def test_explicit_symbols_stay_in_phase_and_follow_plan_order(self):
        plan=dict(holdings=list(HOLDINGS),securities=[dict(symbol=code) for code in
                   sorted(list(HOLDINGS)+['000001.SH','510300.SH'])])
        self.assertEqual(ordered(plan,'remaining',['510300.SH','000001.SH']),['000001.SH','510300.SH'])
        self.assertEqual(ordered(plan,'all',['000001.SH',HOLDINGS[0]]),[HOLDINGS[0],'000001.SH'])
        for selected in ([], ['000001.SH','000001.SH'], [HOLDINGS[0]], ['999999.SH']):
            with self.subTest(selected=selected), self.assertRaises(ValueError):
                ordered(plan,'remaining',selected)


if __name__=='__main__':unittest.main()
