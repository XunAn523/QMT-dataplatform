from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from historical.hikyuu.ingest.daily_market_calendar import capture_calendar
from historical.hikyuu.ingest.daily_market_run_plan import build_plan
from historical.hikyuu.ingest.daily_market_server import process_delivery
from historical.hikyuu.ingest.market_daily_holdings import PREVIOUS_HOLDINGS
from historical.hikyuu.ingest.test_daily_market_process_symbol import DailySymbolProcessingTests, FakeDB
from historical.hikyuu.ingest.test_daily_market_run_plan import DailyRunPlanTests


class DailyServerTests(unittest.TestCase):
    def setUp(self):
        zone=timezone(timedelta(hours=8))
        api=Mock()
        api.get_trading_calendar.return_value=['20261104']
        api.get_trading_dates.return_value=[int(datetime(2026,11,4,tzinfo=zone).timestamp()*1000)]
        self.calendar=capture_calendar(api,'2026-11-04',datetime(2026,11,4,16,tzinfo=zone))
        self.plan=build_plan(DailyRunPlanTests().catalog(),'2026-11-04')
    def test_delivery_persists_one_symbol_result_before_next_and_replays(self):
        db=FakeDB()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            folder,digest=DailySymbolProcessingTests().sample(root,'2026-11-04',100)
            state=Path(root)/'server'
            result=process_delivery(db,self.plan,self.calendar,folder,digest,state,lock_factory=lambda table:nullcontext())
            replay=process_delivery(db,self.plan,self.calendar,folder,digest,state,lock_factory=lambda table:nullcontext())
            self.assertTrue((state/'delivery-results'/(digest+'.json')).is_file())
        self.assertEqual(result['status'],'SYMBOL_VERIFIED',result)
        self.assertEqual(result['phase'],'HOLDINGS')
        self.assertFalse(result['delivery_replay'])
        self.assertTrue(replay['delivery_replay'])
        self.assertTrue(result['production_writes_this_delivery'])
        self.assertFalse(replay['production_writes_this_delivery'])
        self.assertEqual(len(db.requests),12)
    def test_unconfirmed_market_does_not_write_or_finalize(self):
        self.calendar['markets']['SH']['status']='UNCONFIRMED'
        db=FakeDB()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            folder,digest=DailySymbolProcessingTests().sample(root,'2026-11-04',100)
            result=process_delivery(db,self.plan,self.calendar,folder,digest,Path(root)/'server',
                                    lock_factory=lambda table:nullcontext())
            self.assertFalse((Path(root)/'server'/'delivery-results'/(digest+'.json')).exists())
        self.assertEqual(result['status'],'TRADING_DAY_UNCONFIRMED')
        self.assertEqual(db.requests,[])

    def test_delivery_accepts_previous_plan_without_the_new_holdings(self):
        catalog = [row for row in DailyRunPlanTests().catalog()
                   if row['code'] + '.' + row['market'] in PREVIOUS_HOLDINGS]
        plan = build_plan(catalog, '2026-11-04', holdings=PREVIOUS_HOLDINGS)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            folder, digest = DailySymbolProcessingTests().sample(root, '2026-11-04', 100)
            result = process_delivery(FakeDB(), plan, self.calendar, folder, digest, Path(root)/'server',
                                      lock_factory=lambda table: nullcontext())
        self.assertEqual(result['status'], 'SYMBOL_VERIFIED')
        self.assertEqual(result['phase'], 'HOLDINGS')

    def test_daily_delivery_checks_recent_write_journal(self):
        db=FakeDB()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            folder,digest=DailySymbolProcessingTests().sample(root,'2026-11-04',100)
            journal=(Path(root)/'terminal-recent-continuity'/('a'*64)/'runs'/'2026-11-04'/
                     '600519_SH'/'min5_k'/('f'*64))
            journal.mkdir(parents=True)
            (journal/'insert-attempt.json').write_text(json.dumps({'status':'INSERT_PENDING_OR_ATTEMPTED'}))
            result=process_delivery(db,self.plan,self.calendar,folder,digest,Path(root)/'server',
                                    lock_factory=lambda table:nullcontext())
        self.assertEqual(next(p['status'] for p in result['periods'] if p['table']=='min5_k'),'REVIEW_REQUIRED')
        self.assertNotIn('min5_k',db.requests)


if __name__ == '__main__':
    unittest.main()
