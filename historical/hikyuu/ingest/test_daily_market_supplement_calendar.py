import unittest

from historical.hikyuu.ingest.daily_market_calendar_bundle import decode, encode
from historical.hikyuu.ingest.daily_market_supplement_calendar import select
from historical.hikyuu.ingest.daily_scratch_publication import digest
from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS
from historical.hikyuu.ingest.market_daily_schedule import PERIODS
from historical.hikyuu.ingest.test_daily_market_supplement_manifest import SupplementManifestTests, sha


class SupplementCalendarTests(unittest.TestCase):
    def setUp(self):
        self.fixture=SupplementManifestTests()
        self.fixture.setUp()
        evidence=decode(self.fixture.calendar,sha(self.fixture.calendar),sha(self.fixture.old),'2026-11-06')
        self.ack=dict(schema='terminal-daily-symbol-result-v1',status='SYMBOL_VERIFIED',
                      plan_sha256=sha(self.fixture.old),trade_day='2026-11-06',
                      code=HOLDINGS[0],bundle_sha256='1'*64,cache_cleanup_authorized=False,
                      production_writes=True,calendar_evidence_sha256=digest(evidence),
                      periods=[dict(table=t,status='VERIFIED') for t,_ in PERIODS])

    def test_requires_calendar_used_by_a_verified_daily_ack(self):
        selected=select(self.fixture.old,sha(self.fixture.old),[self.ack],[self.fixture.calendar])
        self.assertEqual(selected,(sha(self.fixture.calendar),self.fixture.calendar))
        self.ack['calendar_evidence_sha256']='0'*64
        with self.assertRaisesRegex(ValueError,'No accepted original calendar'):
            select(self.fixture.old,sha(self.fixture.old),[self.ack],[self.fixture.calendar])

    def test_calendar_for_another_plan_does_not_authorize_supplement(self):
        evidence=decode(self.fixture.calendar,sha(self.fixture.calendar),sha(self.fixture.old),'2026-11-06')
        wrong=encode(evidence,sha(self.fixture.new))
        with self.assertRaisesRegex(ValueError,'No accepted original calendar'):
            select(self.fixture.old,sha(self.fixture.old),[self.ack],[wrong])


if __name__=='__main__':
    unittest.main()
