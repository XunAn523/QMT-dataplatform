import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from hikyuu_daily_recovery import DailyStageError
from reference_directory_recovery import recover_pending


def save(path, value):
    path.write_text(json.dumps(value), encoding='utf-8')


class DirectoryRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=Path.cwd())
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'retry.json'
        save(self.path, dict(status='STOCK_DIRECTORY_RETRY_PENDING',
                             failed_stage='stock_directory', production_writes=False,
                             do_not_rerun=False, report_directory='original'))
        self.clear = Mock()

    def test_success_is_durable_and_not_replayed(self):
        sync = Mock(return_value=dict(status='STOCK_DISCOVERY_VERIFIED',
                                      production_writes=True, inserted_rows=1))
        connector = Mock()
        result = recover_pending(self.path, sync_directory=sync, assert_clear=self.clear,
                                 save=save, coverage_connector=connector)
        self.assertEqual(result['status'], 'DIRECTORY_RETRY_VERIFIED')
        sync.assert_called_once_with(execute=True, coverage_connector=connector)
        result = recover_pending(self.path, sync_directory=sync, assert_clear=self.clear, save=save)
        self.assertEqual(result['status'], 'DIRECTORY_RETRY_NOT_REQUIRED')
        self.assertEqual(sync.call_count, 1)

    def test_safe_source_failure_remains_pending(self):
        failure=DailyStageError(dict(error='unavailable', error_type='ConnectionError',
                                    failed_stage='stock_directory',
                                    production_writes=False, do_not_rerun=False))
        result=recover_pending(self.path, sync_directory=Mock(side_effect=failure),
                               assert_clear=self.clear, save=save)
        self.assertEqual(result['status'], 'DIRECTORY_RETRY_PENDING')
        self.assertEqual(json.loads(self.path.read_text())['status'], 'STOCK_DIRECTORY_RETRY_PENDING')

    def test_ambiguous_write_never_becomes_no_write_retry(self):
        failure=DailyStageError(dict(error='unknown', error_type='TimeoutError',
                                    production_writes=None, do_not_rerun=True))
        with self.assertRaises(DailyStageError):
            recover_pending(self.path, sync_directory=Mock(side_effect=failure),
                            assert_clear=self.clear, save=save)
        self.assertEqual(json.loads(self.path.read_text())['status'], 'STOCK_DIRECTORY_RETRY_PENDING')

    def test_no_write_validation_error_remains_visible_and_can_be_rechecked(self):
        failure = DailyStageError(dict(error='conflict', error_type='ValueError',
                                       failed_stage='stock_directory',
                                       production_writes=False, do_not_rerun=False))
        result = recover_pending(self.path, sync_directory=Mock(side_effect=failure),
                                 assert_clear=self.clear, save=save)
        self.assertEqual(result['status'], 'DIRECTORY_REVIEW_PENDING')
        self.assertEqual(json.loads(self.path.read_text())['status'], 'STOCK_DIRECTORY_REVIEW_PENDING')
        result = recover_pending(self.path, sync_directory=Mock(return_value=dict(
            status='STOCK_DISCOVERY_VERIFIED', production_writes=False)), assert_clear=self.clear, save=save)
        self.assertEqual(result['status'], 'DIRECTORY_RETRY_VERIFIED')

    def test_guard_prevents_replay_of_uncertain_previous_send(self):
        sync=Mock()
        with self.assertRaises(ValueError):
            recover_pending(self.path, sync_directory=sync,
                            assert_clear=Mock(side_effect=ValueError('unresolved')),
                            save=save)
        sync.assert_not_called()

    def test_completed_regular_run_is_not_replayed(self):
        save(self.path, dict(status='STOCK_DISCOVERY_VERIFIED', production_writes=True))
        sync=Mock()
        result=recover_pending(self.path, sync_directory=sync,
                               assert_clear=self.clear, save=save)
        self.assertEqual(result['status'], 'DIRECTORY_RETRY_NOT_REQUIRED')
        sync.assert_not_called()


if __name__ == '__main__':
    unittest.main()
