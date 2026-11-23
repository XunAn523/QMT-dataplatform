from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch,Mock,MagicMock
from types import SimpleNamespace

from historical.hikyuu.ingest.daily_market_supplement_prepare import prepare
from historical.hikyuu.ingest.run_daily_supplement_capture import select
from historical.hikyuu.ingest.test_daily_market_supplement_manifest import SupplementManifestTests, sha
from historical.hikyuu.ingest.test_daily_packed_delivery import LocalSFTP


class SupplementCaptureTests(unittest.TestCase):
    def test_recovery_scopes_fresh_source_to_the_lease_attempt(self):
        from historical.hikyuu.ingest import run_daily_supplement_capture as module
        from historical.qmt_kline.delivery import windows_daily_sftp_cli as cli
        now=datetime(2026,11,11,16,tzinfo=timezone(timedelta(hours=8)))
        lease=dict(run_id='a'*32,fresh_symbols=['920085.BJ'])
        selected=({'plan_sha256':'b'*64},{'calendar_sha256':'c'*64,'trade_day':'2026-11-10'},
                  ['688827.SH','920085.BJ'],lease)
        ssh,sftp=MagicMock(),MagicMock(); sftp.listdir.return_value=['ready']
        with patch.object(module,'os',SimpleNamespace(name='nt',environ={})), \
             patch.object(module.socket,'gethostname',return_value='xuanling07'), \
             patch.object(module,'today',return_value=now), \
             patch.object(module,'select',return_value=selected), \
             patch.object(module.subprocess,'run',return_value=SimpleNamespace(returncode=0)) as run, \
             patch.object(cli,'config_from_environment',return_value=SimpleNamespace(remote_root='/remote/qmt_kline')), \
             patch.object(cli,'connect_sftp',return_value=(ssh,sftp)), \
             patch('sys.argv',['supplement','--launcher','run.py','--terminal','terminal','--integrated']):
            self.assertEqual(module.main(),0)
        original,fresh=[call.args[0] for call in run.call_args_list]
        self.assertIn('688827.SH',original); self.assertNotIn('--source-attempt',original)
        self.assertIn('920085.BJ',fresh); self.assertIn('--source-attempt',fresh)
        self.assertIn('a'*32,fresh)

    def test_only_fresh_hash_bound_lease_starts_selected_symbol(self):
        fixture=SupplementManifestTests()
        fixture.setUp()
        now=datetime(2026,11,6,18,1,tzinfo=timezone(timedelta(hours=8)))
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root=Path(folder).resolve()
            plans=root/'hikyuu_market_daily_plans'
            calendars=root/'hikyuu_market_daily_calendars'
            supplements=root/'hikyuu_market_daily_supplements'
            plans.mkdir()
            (plans/('plan_'+sha(fixture.old)+'.json')).write_bytes(fixture.old)
            result=prepare(fixture.old,sha(fixture.old),fixture.calendar,sha(fixture.calendar),
                [dict(market='BJ',code='920085',type=11,valid=1,startDate=20261106)],
                plan_root=plans,calendar_root=calendars,manifest_root=supplements)
            key=Path(result['index']).stem.removeprefix('index_')
            name='ready_'+key+'.json'
            lease=dict(schema='terminal-daily-supplement-lease-v1',index_key=key,
                       plan_sha256=result['plan_sha256'],run_id='a'*32,expires_at=int(now.timestamp())+120)
            (supplements/name).write_text(json.dumps(lease),encoding='utf-8')
            with patch('historical.hikyuu.ingest.run_daily_supplement_capture.time.time',return_value=now.timestamp()):
                selected=select(LocalSFTP(),root.as_posix(),[name],now=now)
                self.assertEqual(selected[2],['920085.BJ'])
                lease['symbols']=['920085.BJ']; lease['fresh_symbols']=['920085.BJ']
                (supplements/name).write_text(json.dumps(lease),encoding='utf-8')
                selected=select(LocalSFTP(),root.as_posix(),[name],now=now)
                self.assertEqual(selected[3]['fresh_symbols'],['920085.BJ'])
                lease['symbols']=['000001.SH']; lease['fresh_symbols']=[]
                (supplements/name).write_text(json.dumps(lease),encoding='utf-8')
                self.assertIsNone(select(LocalSFTP(),root.as_posix(),[name],now=now))
                lease['expires_at']=int(now.timestamp())-1
                (supplements/name).write_text(json.dumps(lease),encoding='utf-8')
                self.assertIsNone(select(LocalSFTP(),root.as_posix(),[name],now=now))


if __name__=='__main__':
    unittest.main()
