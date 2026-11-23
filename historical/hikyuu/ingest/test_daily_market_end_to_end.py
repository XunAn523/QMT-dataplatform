from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

import pandas as pd

from historical.hikyuu.ingest.daily_market_bundle import sha
from historical.hikyuu.ingest.daily_market_calendar import capture_calendar
from historical.hikyuu.ingest.daily_market_capture_queue import capture_and_deliver
from historical.hikyuu.ingest.daily_market_run_plan import build_plan
from historical.hikyuu.ingest.daily_market_server import process_delivery
from historical.hikyuu.ingest.test_daily_market_process_symbol import FakeDB
from historical.hikyuu.ingest.test_daily_market_run_plan import DailyRunPlanTests


class DailyEndToEndTests(unittest.TestCase):
    def test_holdings_can_complete_before_index_and_both_replay_without_writes(self):
        zone=timezone(timedelta(hours=8))
        at=datetime(2026,11,4,16,tzinfo=zone)
        labels={'1w':'20261108','1mon':'20261130','1q':'20261231','1hy':'20261231','1y':'20261231'}
        api=Mock()
        api.get_trading_calendar.return_value=['20261104']
        api.get_trading_dates.return_value=[int(datetime(2026,11,4,tzinfo=zone).timestamp()*1000)]
        def get(fields,codes,**kwargs):
            period=kwargs['period']
            label=labels.get(period,'20261104' if period=='1d' else '20261104150000')
            fmt='%Y%m%d' if len(label)==8 else '%Y%m%d%H%M%S'
            ms=int(datetime.strptime(label,fmt).replace(tzinfo=zone).timestamp()*1000)
            frame=pd.DataFrame([dict(time=ms,open=12,high=13,low=11,close=12,volume=123456,amount=300)],index=[label])
            return {codes[0]:frame}
        api.get_market_data_ex.side_effect=get
        calendar=capture_calendar(api,'2026-11-04',at)
        plan=build_plan(DailyRunPlanTests().catalog(),'2026-11-04')
        db=FakeDB()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp)
            remote=root/'remote'
            remote.mkdir()
            def deliver(files):
                digest=sha(files['bundle.json'])
                folder=remote/digest
                if not folder.exists():
                    folder.mkdir()
                    for name,data in files.items(): (folder/name).write_bytes(data)
                return digest
            for index,code in enumerate(('600519.SH','000001.SH')):
                sent=capture_and_deliver(api,code,'2026-11-04',at,root/'source',
                                         lock_factory=lambda symbol:nullcontext(),deliver=deliver)
                result=process_delivery(db,plan,calendar,remote/sent['bundle_sha256'],sent['bundle_sha256'],
                                        root/'server',lock_factory=lambda table:nullcontext())
                self.assertEqual(result['status'],'SYMBOL_VERIFIED')
                self.assertEqual(result['phase'],'HOLDINGS' if index==0 else 'REMAINING_MARKET')
                self.assertTrue((root/'server'/'delivery-results'/(sent['bundle_sha256']+'.json')).is_file())
                replay=process_delivery(db,plan,calendar,remote/sent['bundle_sha256'],sent['bundle_sha256'],
                                        root/'server',lock_factory=lambda table:nullcontext())
                self.assertTrue(replay['delivery_replay'])
                self.assertFalse(replay['production_writes_this_delivery'])
            index_row=next(r for r in db.tables['min_k'] if r['market']=='SH' and r['code']=='000001')
            self.assertEqual(index_row['volume'],123456000)
            self.assertEqual(len(db.requests),24)


if __name__=='__main__':unittest.main()
