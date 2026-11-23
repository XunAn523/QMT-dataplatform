import unittest

from historical.hikyuu.ingest.publish_daily_market_pilot import client_cases, validate_preflight, verify_current_preflight
from historical.hikyuu.ingest.rehearse_daily_market_classes import SYMBOLS
from historical.hikyuu.ingest.market_daily_schedule import PERIODS
from historical.hikyuu.ingest.test_daily_market_bundle import DailyMarketBundleTests


class DailyPilotTests(unittest.TestCase):
    def test_preflight_refuses_conflicts_duplicates_and_material_loss(self):
        ok=dict(status='DAILY_DELIVERY_PREFLIGHT_NO_WRITES',production_writes=False,
                periods=[dict(table=table,source=dict(status='ENCODED_NOT_APPROVED',other_loss_rows=0),
                              comparison=dict(source_rows=1,conflicting_keys=0,duplicate_rows=0,target_only_keys=0))
                         for table,_ in PERIODS])
        verify_current_preflight(ok)
        ok['periods'][0]['comparison']['conflicting_keys']=1
        with self.assertRaisesRegex(ValueError,'review'): verify_current_preflight(ok)
        ok['periods'][0]['comparison']['conflicting_keys']=0
        ok['periods'][0]['source']['other_loss_rows']=1
        with self.assertRaisesRegex(ValueError,'review'): verify_current_preflight(ok)

    def test_preflight_binding_and_order(self):
        report=dict(status='REAL_CALENDAR_PREFLIGHT_NO_WRITES',production_writes=False,plan_sha256='a'*64,
                    calendar_sha256='b'*64,class_sha256='c'*64,results=[dict(code=c) for c in SYMBOLS])
        self.assertEqual(len(validate_preflight(report,'a'*64,'b'*64,'c'*64)),4)
        report['results'].reverse()
        with self.assertRaisesRegex(ValueError,'symbols'): validate_preflight(report,'a'*64,'b'*64,'c'*64)

    def test_client_cases_use_original_encoded_volume_and_period_labels(self):
        source,raw=DailyMarketBundleTests().capture()
        cases,expected=client_cases([('000001.SH',source,raw)])
        self.assertEqual(len(cases),12)
        self.assertEqual(expected['min_k'][0]['volume'],123456000)
        week=next(x for x in cases if x['table']=='week_k')
        self.assertEqual(week['start'],202611080000)
        self.assertEqual(week['end'],202611090000)


if __name__=='__main__':unittest.main()
