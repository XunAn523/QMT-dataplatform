import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from historical.hikyuu.ingest import history_cooperative_restart_check as check
from historical.hikyuu.ingest.terminal_minute_schedule import digest


class HistoryRestartChecks(unittest.TestCase):
    def test_resumable_and_unsafe_states(self):
        for status in check.TASKS:
            self.assertEqual(check.state_risks({'status': status}), [])
        for status in check.CACHE:
            self.assertEqual(check.state_risks({'status': 'ACK_VERIFIED', 'cache_cleanup': {'status': status}}), [])
        for cache in ({}, {'status': 'MOVE_PENDING_OR_ATTEMPTED'}, {'status': 'QUARANTINED'},
                      {'status': 'DELETE_PENDING_OR_ATTEMPTED'}):
            self.assertTrue(check.state_risks({'status': 'ACK_VERIFIED', 'cache_cleanup': cache}))
        self.assertTrue(check.state_risks({'status': 'ACK_VERIFIED', 'export_cleanup': {'status': 'STARTED'}}))
        self.assertFalse(check.state_risks({'status': 'ACK_VERIFIED', 'export_cleanup': {'status': 'VERIFIED'}}))
        self.assertTrue(check.state_risks({'status': 'UNKNOWN'}))

    def test_inspect_detects_corruption_and_unsafe_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'STOP').touch()
            (root / 'runner.lock').touch()
            (root / 'symbol_locks').mkdir()
            tasks = root / 'tasks'
            tasks.mkdir()
            for name, value in [('good.json', {'status': 'DELIVERED'}),
                                ('unsafe.json', {'status': 'ACK_VERIFIED', 'cache_cleanup': {'status': 'QUARANTINED'}})]:
                (tasks / name).write_text(json.dumps({'data': value, 'sha256': digest(value)}), encoding='utf-8')
            (tasks / 'corrupt.json').write_text('{}', encoding='utf-8')
            with patch.object(check, 'locked', return_value=False):
                result = check.inspect_states(root)
            self.assertEqual(result['tasks'], 3)
            self.assertEqual(result['risky_states'], 2)
            self.assertEqual(result['status'], 'HISTORY_STOPPED_REQUIRES_REVIEW')

    def test_busy_runner_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'STOP').touch()
            with patch.object(check, 'locked', return_value=True):
                with self.assertRaisesRegex(ValueError, 'runner still active'):
                    check.inspect_states(root)


if __name__ == '__main__':
    unittest.main()
