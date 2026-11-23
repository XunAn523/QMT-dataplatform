import tempfile
import unittest
from pathlib import Path
from unittest import mock

from historical.hikyuu.ingest import audit_holdings_backfill_state as states
from historical.hikyuu.ingest import audit_holdings_minute_database as database
from historical.hikyuu.ingest.run_terminal_holdings_backfill import save, save_state
from historical.hikyuu.ingest.terminal_minute_schedule import digest, make_plan, task_id


class BackfillAuditTests(unittest.TestCase):
    def plan(self):
        return make_plan(dict(status='TERMINAL_INSTRUMENT_METADATA_CAPTURED_NO_DOWNLOAD',
            market_data_downloaded=False, symbols=[dict(code=f'{i:06d}.SZ', status='OBSERVED',
            identity_matches=True) for i in range(26)]))

    def test_checkpoint_counts_and_distinguishes_unresolved(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary)
            plan = self.plan()
            save(root/'plan.json', dict(data=plan, sha256=digest(plan)))
            code, window = plan['symbols'][0], plan['windows'][0]
            path = root/'tasks'/(task_id(code, window)+'.json')
            save_state(path, dict(code=code, **window, status='ACK_VERIFIED', cache_cleanup=dict(status='CLEANED')))
            code2, window2 = plan['symbols'][1], plan['windows'][0]
            save_state(root/'tasks'/(task_id(code2, window2)+'.json'),
                dict(code=code2, **window2, status='EMPTY_UNRESOLVED'))
            result = states.inspect(root)
            self.assertFalse(result['all_windows_terminal'])
            self.assertEqual(result['states']['ACK_VERIFIED'], 1)
            self.assertEqual(result['states']['EMPTY_UNRESOLVED'], 1)
            self.assertEqual(result['states']['NOT_STARTED'], 1324)
            self.assertEqual(result['cache_cleanup']['CLEANED'], 1)

    def test_plan_tampering_is_rejected(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary)
            save(root/'plan.json', dict(data=self.plan(), sha256='wrong'))
            with self.assertRaisesRegex(ValueError, 'integrity'):
                states.inspect(root)

    def test_database_summary_counts_rows_without_assuming_completeness(self):
        symbols = [dict(symbol=f'{i:06d}.SZ') for i in range(26)]
        original = dict(status='HOLDINGS_MINUTE_INVENTORY_NO_WRITES', symbols=symbols)
        existing = dict(symbols=[dict(symbol='000000.SZ', days=[
            dict(day='2024-03-06', rows='241', unique_dates='240')])], limitations=[])
        with mock.patch.object(database, 'inventory', return_value=existing):
            result = database.audit(object(), original)
        self.assertEqual(result['symbols'][0]['range_rows'], 241)
        self.assertEqual(result['symbols'][0]['range_duplicate_rows'], 1)
        self.assertIn('does not prove', result['limitations'][-1])


if __name__ == '__main__':
    unittest.main()
