from contextlib import nullcontext
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest.run_daily_market_delivery import run
from historical.hikyuu.ingest.test_daily_market_process_symbol import DailySymbolProcessingTests, FakeDB
from historical.hikyuu.ingest.test_daily_market_server import DailyServerTests


class DailyDeliveryRunTests(unittest.TestCase):
    def fixture(self,root):
        source=DailySymbolProcessingTests()
        folder,digest=source.sample(root,'2026-11-04',100)
        server=DailyServerTests()
        server.setUp()
        return folder,digest,server.plan,server.calendar
    def db(self):
        class DB(FakeDB):
            def rows(self,sql,**kwargs):
                if 'timezone()' in sql: return [dict(timezone='Asia/Shanghai')]
                return super().rows(sql,**kwargs)
        return DB()
    def test_preflight_only_reads(self):
        db=self.db()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            folder,digest,plan,calendar=self.fixture(root)
            with patch('historical.hikyuu.ingest.run_daily_market_delivery.validate_layout',return_value={}):
                result=run(db,plan,calendar,folder,digest,'preflight',Path(root)/'control',Path(root)/'minute.lock')
        self.assertEqual(result['status'],'DAILY_DELIVERY_PREFLIGHT_NO_WRITES')
        self.assertEqual(len(result['periods']),12)
        self.assertEqual(db.requests,[])
    def test_execute_is_per_symbol_and_replay_is_idempotent(self):
        db=self.db()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            folder,digest,plan,calendar=self.fixture(root)
            with patch('historical.hikyuu.ingest.run_daily_market_delivery.validate_layout',return_value={}), \
                 patch('historical.hikyuu.ingest.run_daily_market_delivery.checked_writer_lock',return_value=nullcontext()):
                result=run(db,plan,calendar,folder,digest,'execute',Path(root)/'control',Path(root)/'minute.lock')
                replay=run(db,plan,calendar,folder,digest,'execute',Path(root)/'control',Path(root)/'minute.lock')
        self.assertEqual(result['status'],'SYMBOL_VERIFIED')
        self.assertTrue(replay['delivery_replay'])
        self.assertEqual(len(db.requests),12)


if __name__ == '__main__':
    unittest.main()
