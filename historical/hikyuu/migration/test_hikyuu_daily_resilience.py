"""Exercise read retry boundaries without replaying production writes."""
import unittest
from pathlib import Path
import subprocess
import tempfile
from unittest.mock import patch
from urllib.error import HTTPError
from contextlib import nullcontext
from hikyuu_daily_recovery import DailyStageError
from hikyuu_daily_wecom import message_for

import run_hikyuu_daily_incremental as runner
from prepare_hikyuu_daily_incremental import MetadataAuditError
import prepare_hikyuu_daily_incremental as prepare_module


class DailyResilienceTests(unittest.TestCase):
    def test_only_known_read_only_audit_timeouts_are_retryable(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root=Path(folder)
            error=subprocess.TimeoutExpired('audit',1800)
            with patch.object(prepare_module.subprocess,'run',side_effect=error):
                with self.assertRaises(MetadataAuditError) as caught:
                    prepare_module.run_metadata_audit(root,'finance',
                        'audit_official_current_finance_live.py',[],root/'audit','run_*')
                self.assertTrue(caught.exception.transient_read)
                with self.assertRaises(subprocess.TimeoutExpired):
                    prepare_module.run_metadata_audit(root,'other','other.py',[],root/'other','run_*')

    def test_reference_preflight_retry_never_replays_publish(self):
        with patch.object(runner, 'reference_writer_lock', return_value=nullcontext()), \
                patch.object(runner, 'auth_and_db', return_value=(None, object())), \
                patch.object(runner, 'preflight_reference_updates', side_effect=[
                    TimeoutError(), dict(report_directory='/plan')]) as preflight, \
                patch.object(runner, 'publish_reference_updates', return_value={'status': 'OK'}) as publish, \
                patch.object(runner.time, 'sleep'):
            self.assertEqual(runner.sync_reference_updates(), {'status': 'OK'})
        self.assertEqual(preflight.call_count, 2)
        publish.assert_called_once()

    def test_publish_timeout_is_never_retried(self):
        with patch.object(runner, 'reference_writer_lock', return_value=nullcontext()), \
                patch.object(runner, 'auth_and_db', return_value=(None, object())), \
                patch.object(runner, 'preflight_reference_updates', return_value=dict(report_directory='/plan')), \
                patch.object(runner, 'publish_reference_updates', side_effect=TimeoutError()) as publish:
            with self.assertRaises(DailyStageError):
                runner.sync_reference_updates()
        publish.assert_called_once()

    def test_failure_notice_names_writes_retry_state_and_report_without_secret(self):
        result = dict(status='HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',
                      failed_stage='kline_prepare', production_writes=True,
                      error_category='TRANSIENT_READ_EXHAUSTED', do_not_rerun=False,
                      error='https://secret.example?key=password', report_directory='/audit',
                      reference_updates=dict(weight_inserted_rows=37, weight_updated_rows=None,
                                             finance_inserted_rows=570, finance_updated_rows=18))
        text = message_for(result)
        for expected in ('权息 37 / 当前财务 588', '重试已耗尽', '/audit', '当前没有自动重跑'):
            self.assertIn(expected, text)
        self.assertNotIn('password', text)
        result['do_not_rerun'] = True
        self.assertIn('禁止直接重跑', message_for(result))

    def test_prepare_timeout_retries_without_republishing_references(self):
        ready = dict(status='HIKYUU_DAILY_NO_NEW_KLINE_DATES_METADATA_VERIFIED_NO_WRITES',
                     report_directory='/plan', metadata=dict(ready=True))
        reference = dict(production_writes=True, weight_inserted_rows=37)
        with patch.object(runner, 'assert_no_unresolved_writes'), \
                patch.object(runner, 'sync_reference_updates', return_value=reference) as sync, \
                patch.object(runner, 'prepare', side_effect=[TimeoutError(), ready]) as prepare, \
                patch.object(runner.time, 'sleep'), patch.object(runner, 'publish') as publish:
            result = runner._run_stock_index_after_directory('2026-10-23', True)
        self.assertEqual(result['status'], runner.METADATA_SUCCESS_STATUS)
        sync.assert_called_once()
        self.assertEqual(prepare.call_count, 2)
        publish.assert_not_called()

    def test_permanent_errors_do_not_retry(self):
        for error in (ValueError('invalid bar'), HTTPError('url', 401, 'auth', {}, None)):
            with self.subTest(error=type(error).__name__), \
                    patch.object(runner, 'prepare', side_effect=error) as prepare, \
                    patch.object(runner.time, 'sleep') as sleep:
                with self.assertRaises(type(error)):
                    runner.prepare_with_retries('2026-10-23')
                prepare.assert_called_once()
                sleep.assert_not_called()

    def test_metadata_network_failure_has_bounded_retry_and_report(self):
        error = MetadataAuditError('current-finance', '/audit', dict(
            error='network exhausted', error_type='TimeoutError', production_writes=False,
            source_failures=[dict(error_type='TimeoutError')]))
        with patch.object(runner, 'assert_no_unresolved_writes'), \
                patch.object(runner, 'sync_reference_updates', return_value=dict(production_writes=True)), \
                patch.object(runner, 'prepare', side_effect=error) as prepare, \
                patch.object(runner.time, 'sleep'), patch.object(runner, 'publish') as publish:
            result = runner._run_stock_index_after_directory('2026-10-23', True)
        self.assertEqual(prepare.call_count, 3)
        self.assertEqual(result['report_directory'], '/audit')
        self.assertTrue(result['production_writes'])
        self.assertFalse(result['do_not_rerun'])
        self.assertEqual(result['error_category'], 'TRANSIENT_READ_EXHAUSTED')
        publish.assert_not_called()

    def test_metadata_semantic_failure_is_not_a_network_retry(self):
        error = MetadataAuditError('current-finance', '/audit', dict(error='bad count'))
        with patch.object(runner, 'prepare', side_effect=error) as prepare:
            with self.assertRaises(MetadataAuditError):
                runner.prepare_with_retries(None)
        prepare.assert_called_once()


if __name__ == '__main__':
    unittest.main()
