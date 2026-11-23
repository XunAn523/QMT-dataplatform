from datetime import datetime, timedelta, timezone
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock

import pandas as pd

from historical.hikyuu.ingest.collect_daily_market_candidate import collect_candidate
from historical.hikyuu.ingest.market_minute_contract import expected_quarters
from historical.hikyuu.ingest.probe_daily_market_classes import MARKET_SHA, SYMBOLS, build_bundle, verify_finished
from historical.hikyuu.ingest.run_terminal_holdings_backfill import save_state
from historical.hikyuu.ingest.terminal_minute_schedule import task_id


class DailyClassProbeTests(unittest.TestCase):
    def test_staged_script_loads_its_modules_from_namespace_package(self):
        source = Path(__file__).resolve().parent
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            stage = Path(tmp)
            for name in ('probe_daily_market_classes.py', 'collect_daily_market_candidate.py',
                         'terminal_long_period_evidence.py'):
                shutil.copyfile(source/name, stage/name)
            code = (
                'import runpy, sys; from pathlib import Path; '
                'runpy.run_path(sys.argv[1], run_name="probe_import_check"); '
                'import historical.hikyuu.ingest.collect_daily_market_candidate as m; '
                'assert Path(m.__file__).resolve().parent == Path(sys.argv[1]).resolve().parent'
            )
            subprocess.run([sys.executable, '-c', code, str(stage/'probe_daily_market_classes.py')],
                           cwd=Path.cwd(), check=True, capture_output=True, text=True)

    def test_only_finished_history_is_eligible(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            save_state(root/'batch-0000.json', dict(schema='terminal-market-quarter-batch-done-v1',
                plan_sha256=MARKET_SHA, batch_index=0, total_tasks=900))
            for window in expected_quarters():
                save_state(root/'tasks'/(task_id(SYMBOLS[0], window)+'.json'),
                           dict(code=SYMBOLS[0], status='ACK_VERIFIED', cache_cleanup=dict(status='DEFERRED'), **window))
            verify_finished(root, SYMBOLS[0])
            window = expected_quarters()[0]
            save_state(root/'tasks'/(task_id(SYMBOLS[0], window)+'.json'),
                       dict(code=SYMBOLS[0], status='ACK_VERIFIED', cache_cleanup=dict(status='MOVE_PENDING_OR_ATTEMPTED'), **window))
            with self.assertRaises(ValueError):
                verify_finished(root, SYMBOLS[0])
            with self.assertRaises(ValueError):
                verify_finished(root, '000333.SZ')

    def test_bundle_preserves_raw_index_volume_and_rejects_tampering(self):
        at = datetime(2026, 11, 3, 16, tzinfo=timezone(timedelta(hours=8)))
        labels = {'1w':'20261108', '1mon':'20261130', '1q':'20261231', '1hy':'20261231', '1y':'20261231'}
        api = Mock()
        def get(fields, codes, **kwargs):
            period = kwargs['period']
            label = labels.get(period, '20261103' if period == '1d' else '20261103150000')
            frame = pd.DataFrame([dict(time=1,open=1,high=1,low=1,close=1,volume=123456,amount=13)], index=[label])
            return {codes[0]: frame}
        api.get_market_data_ex.side_effect = get
        samples = [collect_candidate(api, code, '2026-11-03', at) for code in SYMBOLS]
        bundle = build_bundle(samples)
        self.assertIn(b'123456', bundle['000001_SH__1m-raw.csv'])
        self.assertEqual(len(bundle), 4 * 13 + 1)
        samples[0][1]['1m-raw.csv'] = b'changed'
        with self.assertRaises(ValueError):
            build_bundle(samples)


if __name__ == '__main__':
    unittest.main()
