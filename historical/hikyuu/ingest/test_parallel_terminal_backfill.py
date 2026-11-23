import os
from pathlib import Path
import tempfile
import time
import unittest

from historical.hikyuu.ingest.parallel_terminal_backfill import execute_jobs, jobs_for_canary
from historical.hikyuu.ingest.run_terminal_holdings_backfill import save_state
from historical.hikyuu.ingest.terminal_minute_schedule import task_id


def fake_job(plan, root, terminal, symbol, windows):
    time.sleep(0.25)
    Path(root, symbol + '.json').write_text(str(os.getpid()))
    return dict(status='RUN_CAPTURED_CHUNKS_ACKED_COVERAGE_NOT_VERIFIED',
        counts=dict(ACK_VERIFIED=len(windows), EMPTY_UNRESOLVED=0, REVIEW_REQUIRED=0),
        cache_cleanup_counts=dict(CLEANED=1, NO_FILE=0, DEFERRED=0, COVERED_BY_GROUP=0))


def failing_job(plan, root, terminal, symbol, windows):
    if symbol == '000001.SZ':
        raise RuntimeError('simulated failure')
    time.sleep(0.15)
    return fake_job(plan, root, terminal, symbol, windows)


class ParallelTests(unittest.TestCase):
    def test_parallel_jobs_use_separate_processes_and_aggregate_counts(self):
        jobs = [(f'{i:06d}.SZ', [dict(start='20240301', end='20240306')]) for i in range(4)]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            result = execute_jobs({}, root, root, jobs, workers=4, job=fake_job)
            self.assertEqual(result['counts']['ACK_VERIFIED'], 4)
            self.assertEqual(len({(root/(code+'.json')).read_text() for code, _ in jobs}), 4)

    def test_one_symbol_cannot_be_scheduled_twice(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            with self.assertRaisesRegex(ValueError, 'stock'):
                execute_jobs({}, Path(tmp), Path(tmp), [('000001.SZ', []), ('000001.SZ', [])], job=fake_job)

    def test_worker_failure_requests_safe_stop(self):
        jobs = [(f'{i:06d}.SZ', []) for i in range(3)]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            with self.assertRaisesRegex(RuntimeError, 'simulated'):
                execute_jobs({}, root, root, jobs, workers=3, job=failing_job)
            self.assertTrue((root/'STOP').exists())

    def test_canary_never_restarts_a_completed_window(self):
        windows = [dict(start='20240301', end='20240306'), dict(start='20240201', end='20240229')]
        plan = dict(symbols=['000001.SZ', '000002.SZ'], windows=windows)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            path = root/'tasks'/(task_id('000001.SZ', windows[0])+'.json')
            save_state(path, dict(status='ACK_VERIFIED'))
            self.assertEqual(jobs_for_canary(plan, root), [('000001.SZ', [windows[1]]),
                                                           ('000002.SZ', [windows[0]])])

    def test_canary_avoids_stock_with_cache_operation_in_progress(self):
        windows = [dict(start='20240301', end='20240306'), dict(start='20240201', end='20240229')]
        plan = dict(symbols=['000001.SZ', '000002.SZ'], windows=windows)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            path = root/'tasks'/(task_id('000001.SZ', windows[0])+'.json')
            save_state(path, dict(status='ACK_VERIFIED', cache_cleanup=dict(status='SNAPSHOT_DELIVERED')))
            self.assertEqual(jobs_for_canary(plan, root), [('000002.SZ', [windows[0]])])


if __name__ == '__main__':
    unittest.main()
