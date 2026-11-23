import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
import unittest

from historical.hikyuu.ingest.daily_market_supplement_prepare import prepare
from historical.hikyuu.ingest.test_daily_market_supplement_manifest import SupplementManifestTests, sha
from historical.hikyuu.ingest.daily_market_calendar import capture_calendar
from historical.hikyuu.ingest.daily_market_calendar_bundle import encode as calendar_encode
from historical.hikyuu.ingest.test_daily_market_plan_supplement import API


class SupplementPrepareTests(unittest.TestCase):
    def test_preparation_replays_same_immutable_artifacts(self):
        fixture=SupplementManifestTests()
        fixture.setUp()
        additions=[dict(market='BJ',code='920085',type=11,valid=1,startDate=20261106)]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root=Path(folder)
            kwargs=dict(plan_root=root/'plans',calendar_root=root/'calendars',manifest_root=root/'manifests')
            first=prepare(fixture.old,sha(fixture.old),fixture.calendar,sha(fixture.calendar),additions,**kwargs)
            again=prepare(fixture.old,sha(fixture.old),fixture.calendar,sha(fixture.calendar),additions,**kwargs)
            self.assertEqual(first,again)
            self.assertEqual(first['symbols'],['920085.BJ'])
            self.assertFalse(first['production_writes'])
            self.assertFalse(first['historical_asof_verified'])
            other=calendar_encode(capture_calendar(API(),'2026-11-06',
                datetime(2026,11,6,15,31,tzinfo=timezone(timedelta(hours=8)))),sha(fixture.old))
            replay=prepare(fixture.old,sha(fixture.old),other,sha(other),additions,**kwargs)
            self.assertEqual(replay,first)

    def test_future_listing_creates_no_artifacts(self):
        fixture=SupplementManifestTests()
        fixture.setUp()
        additions=[dict(market='BJ',code='920085',type=11,valid=1,startDate=20261109)]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root=Path(folder)
            result=prepare(fixture.old,sha(fixture.old),fixture.calendar,sha(fixture.calendar),additions,
                           plan_root=root/'plans',calendar_root=root/'calendars',manifest_root=root/'manifests')
            self.assertEqual(result['status'],'SUPPLEMENT_NOT_REQUIRED')
            self.assertEqual(list(root.iterdir()),[])


if __name__=='__main__':
    unittest.main()
