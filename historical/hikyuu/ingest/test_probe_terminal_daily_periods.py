import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

import pandas as pd

from historical.hikyuu.ingest.probe_terminal_daily_periods import CODE, capture_period, check_finished_history, MARKET_SHA
from historical.hikyuu.ingest.market_minute_contract import expected_quarters
from historical.hikyuu.ingest.run_terminal_holdings_backfill import save_state
from historical.hikyuu.ingest.terminal_minute_schedule import task_id


class DailyPeriodProbeTests(unittest.TestCase):
    def test_probe_stores_raw_two_views_with_unadjusted_no_fill(self):
        api = Mock()
        frame = pd.DataFrame([dict(time=1, open=1, high=1, low=1, close=1, volume=10, amount=20)], index=['20261103'])
        api.get_market_data_ex.return_value = {CODE: frame}
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            out = Path(tmp)
            result = capture_period(api, CODE, '1w', out)
            self.assertEqual(result['views'][0]['status'], 'DATA')
            self.assertTrue(result['same_last_index'])
            self.assertFalse(result['last_values_changed'])
            self.assertTrue((out/'1w-20261103.csv').is_file())
            self.assertEqual(api.get_market_data_ex.call_count, 2)
            self.assertFalse(api.get_market_data_ex.call_args.kwargs['fill_data'])
            self.assertEqual(api.get_market_data_ex.call_args.kwargs['dividend_type'], 'none')

    def test_download_error_does_not_invent_empty_or_abort_other_views(self):
        api = Mock()
        api.download_history_data.side_effect = RuntimeError('unsupported')
        api.get_market_data_ex.return_value = {}
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            result = capture_period(api, CODE, '2h', Path(tmp))
        self.assertEqual(result['download_error']['type'], 'RuntimeError')
        self.assertEqual([v['status'] for v in result['views']], ['NO_FRAME', 'NO_FRAME'])

    def test_only_already_completed_history_symbol_can_be_probed(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            save_state(root/'batch-0000.json', dict(schema='terminal-market-quarter-batch-done-v1',
                plan_sha256=MARKET_SHA, batch_index=0, total_tasks=900))
            for window in expected_quarters():
                save_state(root/'tasks'/(task_id(CODE, window)+'.json'),
                           dict(code=CODE, status='ACK_VERIFIED', cache_cleanup=dict(status='DEFERRED'), **window))
            check_finished_history(root)
            window = expected_quarters()[0]
            save_state(root/'tasks'/(task_id(CODE, window)+'.json'), dict(code=CODE, status='PENDING', **window))
            with self.assertRaises(ValueError):
                check_finished_history(root)


if __name__ == '__main__':
    unittest.main()
