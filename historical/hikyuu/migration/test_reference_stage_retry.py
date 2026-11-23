import unittest
from unittest.mock import Mock

from hikyuu_daily_recovery import DailyStageError
from reference_stage_retry import run_directory_stage, run_reference_stage
from prepare_hikyuu_daily_incremental import MetadataAuditError


def failure(**changes):
    report = dict(error='source unavailable', failed_stage='stock_directory',
                  error_type='ConnectionError', production_writes=False,
                  do_not_rerun=False)
    report.update(changes)
    return DailyStageError(report)


class StageRetryTests(unittest.TestCase):
    def test_transient_failure_recovers(self):
        op = Mock(side_effect=[failure(), {'status': 'STOCK_DISCOVERY_VERIFIED'}])
        clear, record, sleep = Mock(), Mock(), Mock()
        result = run_directory_stage(op, clear, record, sleep=sleep)
        self.assertEqual(result['status'], 'STOCK_DISCOVERY_VERIFIED')
        self.assertEqual(record.call_count, 2)
        sleep.assert_called_once_with(5)

    def test_persistent_source_failure_is_explicitly_pending(self):
        op, record = Mock(side_effect=failure()), Mock()
        result = run_directory_stage(op, Mock(), record, sleep=Mock())
        self.assertEqual(op.call_count, 3)
        self.assertTrue(result['retry_exhausted'])
        self.assertEqual(result['status'], 'STOCK_DIRECTORY_RETRY_PENDING')

    def test_missing_isolated_sdk_does_not_block_other_reference_stages(self):
        op = Mock(side_effect=failure(error_type='ReferenceSDKUnavailable'))
        result = run_directory_stage(op, Mock(), Mock(), sleep=Mock())
        self.assertTrue(result['retry_exhausted'])
        self.assertFalse(result['production_writes'])

    def test_ambiguous_write_and_invalid_identity_are_not_retried(self):
        for change in ({'production_writes': None}, {'production_writes': True},
                       {'do_not_rerun': True}):
            with self.subTest(change=change):
                op = Mock(side_effect=failure(**change))
                with self.assertRaises(DailyStageError):
                    run_directory_stage(op, Mock(), Mock(), sleep=Mock())
                self.assertEqual(op.call_count, 1)

    def test_no_write_identity_error_is_isolated_without_blind_retry(self):
        op=Mock(side_effect=failure(error_type='ValueError'))
        result=run_directory_stage(op, Mock(), Mock(), sleep=Mock())
        self.assertEqual(result['status'], 'STOCK_DIRECTORY_REVIEW_PENDING')
        self.assertFalse(result['production_writes'])
        op.assert_called_once()

    def test_durable_record_failure_prevents_retry(self):
        op = Mock(side_effect=failure())
        with self.assertRaises(OSError):
            run_directory_stage(op, Mock(), Mock(side_effect=OSError()), sleep=Mock())
        self.assertEqual(op.call_count, 1)

    def test_reference_source_retry_then_one_publish(self):
        failure = MetadataAuditError('finance', '/audit', dict(
            error='timeout', error_type='TimeoutError', production_writes=False,
            source_failures=[dict(error_type='TimeoutError')]))
        prepare = Mock(side_effect=[failure, {'report_directory': '/plan'}])
        publish, record, sleep = Mock(return_value={'status': 'VERIFIED'}), Mock(), Mock()
        result = run_reference_stage(prepare, publish, True, Mock(), record, sleep=sleep)
        self.assertEqual(result['status'], 'VERIFIED')
        self.assertEqual(prepare.call_count, 2)
        publish.assert_called_once_with('/plan')
        sleep.assert_called_once_with(5)

    def test_reference_exhaustion_is_pending_but_publish_is_never_retried(self):
        failure = MetadataAuditError('weight', '/audit', dict(
            error='offline', error_type='ConnectionError', production_writes=False))
        publish, record = Mock(), Mock()
        result = run_reference_stage(Mock(side_effect=failure), publish, True,
                                     Mock(), record, sleep=Mock())
        self.assertTrue(result['retry_exhausted'])
        publish.assert_not_called()
        publish = Mock(side_effect=TimeoutError('write uncertain'))
        prepare = Mock(return_value={'report_directory': '/plan'})
        with self.assertRaises(TimeoutError):
            run_reference_stage(prepare, publish, True, Mock(), Mock(), sleep=Mock())
        prepare.assert_called_once()
        publish.assert_called_once()

    def test_read_retry_does_not_hide_validation_or_unproven_write_state(self):
        for report in (
            dict(error='bad identity', error_type='ValueError', production_writes=False,
                 source_failures=[dict(error_type='TimeoutError')]),
            dict(error='timeout', error_type='TimeoutError', production_writes=None),
        ):
            with self.subTest(report=report):
                failure = MetadataAuditError('finance', '/audit', report)
                with self.assertRaises(MetadataAuditError):
                    run_reference_stage(Mock(side_effect=failure), Mock(), True,
                                        Mock(), Mock(), sleep=Mock())

    def test_verified_partial_publish_schedules_fresh_source_retry(self):
        result = dict(status='HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED',
                      report_directory='/published', production_writes=True,
                      finance_held_source_failures=1)
        publish, record = Mock(return_value=result), Mock()
        returned=run_reference_stage(Mock(return_value={'report_directory':'/plan'}),
                                     publish, True, Mock(), record, sleep=Mock())
        self.assertTrue(returned['retry_exhausted'])
        self.assertEqual(record.call_args.args[0]['status'], 'REFERENCE_UPDATES_RETRY_PENDING')
        self.assertFalse(record.call_args.args[0]['production_writes'])
        self.assertTrue(record.call_args.args[0]['previous_publish_writes'])
        publish.assert_called_once()


if __name__ == '__main__':
    unittest.main()
