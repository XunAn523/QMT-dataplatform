"""Only read-only transient probe failures are retried, before one notification."""
from contextlib import nullcontext
import io
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError

import run_hikyuu_daily_incremental as runner


class ProbeRetryTests(unittest.TestCase):
    def test_temporary_read_failure_recovers_without_notification(self):
        with patch.object(runner, 'pending_source_dates', side_effect=[TimeoutError(), True]) as probe, \
                patch.object(runner.time, 'sleep') as sleep, \
                patch.object(runner, 'notify_result') as notify, \
                patch.object(runner, 'daily_run_lock', return_value=nullcontext()), \
                patch('sys.argv', ['runner', '--source-probe']):
            self.assertEqual(runner.main(), 0)
        self.assertEqual(probe.call_count, 2)
        sleep.assert_called_once_with(5)
        notify.assert_not_called()

    def test_exhaustion_alerts_once_and_never_executes_writes(self):
        with patch.object(runner, 'pending_source_dates', side_effect=ConnectionResetError()) as probe, \
                patch.object(runner.time, 'sleep') as sleep, \
                patch.object(runner, 'notify_result', return_value={}) as notify, \
                patch.object(runner, 'run') as execute, \
                patch.object(runner, 'daily_run_lock', return_value=nullcontext()), \
                patch('sys.argv', ['runner', '--source-probe']), patch('sys.stdout', io.StringIO()):
            self.assertEqual(runner.main(), 1)
        self.assertEqual(probe.call_count, 3)
        self.assertEqual(sleep.call_count, 2)
        notify.assert_called_once()
        execute.assert_not_called()
        self.assertFalse(notify.call_args.args[0]['production_writes'])

    def test_auth_validation_and_unknown_io_failures_are_not_retried(self):
        errors = [HTTPError('http://localhost', 401, 'Unauthorized', None, None),
                  HTTPError('http://localhost', 403, 'Forbidden', None, None),
                  ValueError('TDX source differs'), PermissionError('readonly'),
                  URLError('certificate verification failed'),
                  runner.DailyStageError(dict(error='uncertain write', production_writes=None))]
        for error in errors:
            with self.subTest(error=error), \
                    patch.object(runner, 'pending_source_dates', side_effect=error) as probe, \
                    patch.object(runner.time, 'sleep') as sleep:
                with self.assertRaises(type(error)):
                    runner.probe_with_retries()
                probe.assert_called_once()
                sleep.assert_not_called()

    def test_read_http_503_and_wrapped_timeout_retry(self):
        for error in [HTTPError('http://localhost', 503, 'Unavailable', None, None),
                      URLError(TimeoutError())]:
            with self.subTest(error=error), \
                    patch.object(runner, 'pending_source_dates', side_effect=[error, False]) as probe, \
                    patch.object(runner.time, 'sleep'):
                self.assertFalse(runner.probe_with_retries('2026-10-21'))
                self.assertEqual(probe.call_count, 2)
                probe.assert_called_with('2026-10-21')


if __name__ == '__main__':
    unittest.main()
