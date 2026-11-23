from pathlib import Path
import tempfile
import unittest

from historical.hikyuu.ingest.daily_market_supplement_load import load
from historical.hikyuu.ingest.daily_market_supplement_prepare import prepare
from historical.hikyuu.ingest.test_daily_market_supplement_manifest import SupplementManifestTests, sha


class SupplementLoadTests(unittest.TestCase):
    def test_all_content_is_hash_bound_before_capture(self):
        fixture=SupplementManifestTests()
        fixture.setUp()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root=Path(folder)
            roots=dict(plans=root/'plans',calendars=root/'calendars',supplements=root/'supplements')
            roots['plans'].mkdir()
            (roots['plans']/('plan_'+sha(fixture.old)+'.json')).write_bytes(fixture.old)
            result=prepare(fixture.old,sha(fixture.old),fixture.calendar,sha(fixture.calendar),
                [dict(market='BJ',code='920085',type=11,valid=1,startDate=20261106)],
                plan_root=roots['plans'],calendar_root=roots['calendars'],manifest_root=roots['supplements'])
            index_key=Path(result['index']).stem.removeprefix('index_')
            def read(kind,name,limit):
                data=(roots[kind]/name).read_bytes()
                if len(data)>limit: raise ValueError('too large')
                return data
            _, manifest=load(index_key,read)
            self.assertEqual(manifest['symbols'],['920085.BJ'])
            Path(result['calendar']).write_bytes(b'changed')
            with self.assertRaises(ValueError):
                load(index_key,read)


if __name__=='__main__':
    unittest.main()
