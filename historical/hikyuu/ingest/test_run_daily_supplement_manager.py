from datetime import datetime
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest import run_daily_supplement_manager as module


class ManagerTests(unittest.TestCase):
    def run_manager(self, *, hour, integrated, minute=0, completed=False, published=True, parent='123', day='2026-11-11'):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp); (root/('index_'+'a'*64+'.json')).write_text('{}')
            class FixedDatetime(datetime):
                @classmethod
                def now(cls,tz=None): return cls(2026,11,11,hour,minute,tzinfo=tz)
            args=['manager','--launcher','release'] + (['--integrated'] if integrated else [])
            with patch.object(module,'MANIFEST_ROOT',root), \
                 patch.object(module,'os',SimpleNamespace(name='posix',geteuid=lambda:0,getppid=lambda:123)), \
                 patch.object(module,'datetime',FixedDatetime), \
                 patch.object(module,'load',return_value=({},dict(trade_day=day,symbols=['920085.BJ']))), \
                 patch.object(module,'completed',side_effect=[completed,published]), \
                 patch.object(module,'market_idle',return_value=True), \
                 patch.object(module.subprocess,'check_output',return_value=parent), \
                 patch.object(module.subprocess,'run',return_value=SimpleNamespace(returncode=0)) as run, \
                 patch('sys.argv',args):
                result=module.main()
            return result,run

    def test_integrated_processes_after_close_and_propagates_flag(self):
        result,run=self.run_manager(hour=16,integrated=True)
        self.assertEqual(result,0)
        self.assertIn('--integrated',run.call_args.args[0])

    def test_unfinished_work_outside_window_does_not_report_success(self):
        for integrated,hour,minute in ((False,16,0),(True,14,0),(True,23,30)):
            result,run=self.run_manager(hour=hour,minute=minute,integrated=integrated)
            self.assertEqual(result,2)
            run.assert_not_called()
        result,run=self.run_manager(hour=14,integrated=True,completed=True)
        self.assertEqual(result,0)
        run.assert_not_called()

    def test_zero_exit_without_completion_receipt_is_incomplete(self):
        result,run=self.run_manager(hour=16,integrated=True,published=False)
        self.assertEqual(result,2)
        run.assert_called_once()

    def test_integrated_manager_requires_daily_parent(self):
        with self.assertRaisesRegex(ValueError,'daily supervisor'):
            self.run_manager(hour=16,integrated=True,parent='999')

    def test_out_of_window_historical_plan_is_reported_without_starting_receiver(self):
        result,run=self.run_manager(hour=16,integrated=True,day='2026-09-01')
        self.assertEqual(result,2)
        run.assert_not_called()


if __name__=='__main__': unittest.main()
