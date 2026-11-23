"""Exercise the shared-filesystem lease from server to terminal and back."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest import run_daily_supplement_server as server
from historical.hikyuu.ingest.daily_market_supplement_coordinator import run
from historical.hikyuu.ingest.daily_market_supplement_prepare import prepare
from historical.hikyuu.ingest.run_daily_supplement_capture import select
from historical.hikyuu.ingest.test_daily_market_supplement_manifest import SupplementManifestTests, sha
from historical.hikyuu.ingest.test_daily_packed_delivery import LocalSFTP
from historical.hikyuu.ingest.market_daily_schedule import PERIODS


class FakeWorker:
    def __init__(self): self.closed = False
    def poll(self): return 0 if self.closed else None
    def terminate(self): self.closed = True
    def wait(self): return 0


class SupplementPipelineTests(unittest.TestCase):
    def test_source_only_partial_receipt_requests_a_fresh_scoped_attempt(self):
        fixture=SupplementManifestTests(); fixture.setUp()
        now=datetime(2026,11,6,18,1,tzinfo=timezone(timedelta(hours=8)))
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root=Path(folder).resolve(); plans=root/'hikyuu_market_daily_plans'; plans.mkdir()
            calendars=root/'hikyuu_market_daily_calendars'; supplements=root/'hikyuu_market_daily_supplements'
            (plans/('plan_'+sha(fixture.old)+'.json')).write_bytes(fixture.old)
            prepared=prepare(fixture.old,sha(fixture.old),fixture.calendar,sha(fixture.calendar),
                [dict(market='BJ',code='920085',type=11,valid=1,startDate=20261106)],
                plan_root=plans,calendar_root=calendars,manifest_root=supplements)
            key=Path(prepared['index']).stem.removeprefix('index_')
            manifest=dict(symbols=['920085.BJ'],plan_sha256=prepared['plan_sha256'],trade_day='2026-11-06')
            old=dict(code='920085.BJ',status='SYMBOL_PARTIAL_REQUIRES_REVIEW',production_writes=False,
                     periods=[dict(table=t,status='SOURCE_REVIEW_REQUIRED' if i==0 else 'VERIFIED')
                              for i,(t,_) in enumerate(PERIODS)])
            worker,entries=FakeWorker(),{'old':old}
            def send_lease(index,value):
                server.write_lease(index,value)
                selected=select(LocalSFTP(),root.as_posix(),['ready_'+key+'.json'],now=now)
                self.assertEqual(selected[2],['920085.BJ'])
                self.assertEqual(selected[3]['fresh_symbols'],['920085.BJ'])
                self.assertEqual(selected[3]['run_id'],value['run_id'])
                entries['new']=dict(code='920085.BJ',status='SYMBOL_VERIFIED',source_attempt=value['run_id'])
            with patch.object(server,'MANIFEST_ROOT',supplements), \
                 patch('historical.hikyuu.ingest.run_daily_supplement_capture.time.time',return_value=now.timestamp()):
                result=run(key,manifest,snapshot=lambda:entries,start_worker=lambda _:worker,
                    write_lease=send_lease,clear_lease=server.clear_lease,finish=lambda *args:args[-1],
                    stopped=lambda:False,deadline=now.timestamp()+120,clock=lambda:now.timestamp())
            self.assertEqual((result['verified'],result['review']),(1,0))
            self.assertTrue(worker.closed)

    def test_verified_receipt_closes_lease_after_selected_symbol_finishes(self):
        fixture = SupplementManifestTests()
        fixture.setUp()
        now = datetime(2026, 11, 6, 18, 1, tzinfo=timezone(timedelta(hours=8)))
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root = Path(folder).resolve()
            plans = root/'hikyuu_market_daily_plans'
            calendars = root/'hikyuu_market_daily_calendars'
            supplements = root/'hikyuu_market_daily_supplements'
            plans.mkdir()
            (plans/('plan_'+sha(fixture.old)+'.json')).write_bytes(fixture.old)
            prepared = prepare(fixture.old, sha(fixture.old), fixture.calendar, sha(fixture.calendar),
                [dict(market='BJ',code='920085',type=11,valid=1,startDate=20261106)],
                plan_root=plans,calendar_root=calendars,manifest_root=supplements)
            key = Path(prepared['index']).stem.removeprefix('index_')
            manifest = dict(symbols=['920085.BJ'], plan_sha256=prepared['plan_sha256'])
            worker, entries = FakeWorker(), {}
            def send_lease(index, value):
                server.write_lease(index, value)
                selected = select(LocalSFTP(), root.as_posix(), ['ready_'+key+'.json'], now=now)
                self.assertEqual(selected[2], ['920085.BJ'])
                entries['bundle'] = dict(code='920085.BJ',status='SYMBOL_VERIFIED')
            def finish(index, value, summary):
                self.assertTrue(worker.closed)
                self.assertFalse((supplements/('ready_'+key+'.json')).exists())
                return dict(status='SUPPLEMENT_SQL_VERIFIED', **summary)
            with patch.object(server,'MANIFEST_ROOT',supplements), \
                 patch('historical.hikyuu.ingest.run_daily_supplement_capture.time.time',return_value=now.timestamp()):
                result = run(key, manifest, snapshot=lambda:entries, start_worker=lambda _:worker,
                    write_lease=send_lease, clear_lease=server.clear_lease, finish=finish,
                    stopped=lambda:False, deadline=now.timestamp()+120, clock=lambda:now.timestamp())
            self.assertEqual(result['verified'], 1)
            self.assertEqual(result['review'], 0)


if __name__ == '__main__': unittest.main()
