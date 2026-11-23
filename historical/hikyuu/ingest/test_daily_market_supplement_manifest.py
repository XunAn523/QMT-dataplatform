from datetime import datetime, timedelta, timezone
import hashlib
import json
import unittest

from historical.hikyuu.ingest.daily_market_calendar import capture_calendar
from historical.hikyuu.ingest.daily_market_calendar_bundle import encode as calendar_encode
from historical.hikyuu.ingest.daily_market_run_plan import build_plan, canonical
from historical.hikyuu.ingest.daily_market_supplement_manifest import decode, encode
from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS
from historical.hikyuu.ingest.test_daily_market_plan_supplement import API


def sha(value):
    return hashlib.sha256(value).hexdigest()


class SupplementManifestTests(unittest.TestCase):
    def setUp(self):
        catalog=[dict(code=x[:6], market=x[-2:], type=11 if x.endswith('.BJ') else 1, valid=1)
                 for x in HOLDINGS]
        self.old=canonical(build_plan(catalog,'2026-11-06'))
        self.new=canonical(build_plan(catalog+[dict(market='BJ',code='920085',type=11,valid=1)],'2026-11-06'))
        evidence=capture_calendar(API(),'2026-11-06',datetime(2026,11,6,15,30,
                                      tzinfo=timezone(timedelta(hours=8))))
        self.calendar=calendar_encode(evidence,sha(self.old))
        self.payload,self.rebound=encode(self.old,sha(self.old),self.new,sha(self.new),
                                         self.calendar,sha(self.calendar),{'920085.BJ':'2026-11-06'})

    def test_manifest_revalidates_both_plans_and_calendar(self):
        value=decode(self.payload,sha(self.payload),self.old,self.new,self.calendar,self.rebound)
        self.assertEqual(value['symbols'],['920085.BJ'])
        self.assertFalse(value['historical_asof_verified'])

    def test_changed_selected_symbol_or_calendar_is_rejected(self):
        value=json.loads(self.payload)
        value['symbols'].append('600519.SH')
        modified=json.dumps(value,sort_keys=True,separators=(',',':')).encode()
        with self.assertRaisesRegex(ValueError,'manifest or calendar differs'):
            decode(modified,sha(modified),self.old,self.new,self.calendar,self.rebound)
        with self.assertRaisesRegex(ValueError,'manifest or calendar differs'):
            decode(self.payload,sha(self.payload),self.old,self.new,self.calendar,self.calendar)


if __name__=='__main__':
    unittest.main()
