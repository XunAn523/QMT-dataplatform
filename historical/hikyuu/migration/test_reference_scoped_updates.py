import unittest
from unittest.mock import Mock

from reference_scoped_updates import merge, run_scope


class ScopedReferenceTests(unittest.TestCase):
    def test_source_validation_failure_does_not_cancel_independent_finance(self):
        recorded = []
        clear = Mock()
        def prepare(scope):
            if scope == 'weight': raise ValueError('invalid source')
            return {'report_directory':'finance'}
        publish = Mock(return_value=dict(status='VERIFIED', production_writes=True,
                                         finance_inserted_rows=1))
        result = {}
        for scope in ('weight', 'finance'):
            result[scope] = run_scope(scope, prepare=prepare, publish=publish, execute=True,
                                      assert_clear=clear, record=recorded.append, sleep=lambda _:None)
        combined = merge(result)
        self.assertTrue(combined['retry_exhausted'])
        self.assertEqual(result['weight']['status'], 'REFERENCE_SCOPE_REVIEW_PENDING')
        self.assertEqual(result['weight']['error_type'], 'ValueError')
        self.assertEqual(combined['finance_inserted_rows'], 1)
        publish.assert_called_once_with('finance')

    def test_publication_failure_escapes_without_classification_as_no_write(self):
        record=Mock()
        with self.assertRaises(TimeoutError):
            run_scope('weight', prepare=lambda _: {'report_directory':'weight'},
                      publish=Mock(side_effect=TimeoutError('unknown')), execute=True,
                      assert_clear=Mock(), record=record, sleep=lambda _:None)
        record.assert_not_called()

    def test_unresolved_write_guard_stops_before_reading_or_writing(self):
        prepare, publish = Mock(), Mock()
        with self.assertRaises(ValueError):
            run_scope('finance', prepare=prepare, publish=publish, execute=True,
                      assert_clear=Mock(side_effect=ValueError('uncertain')),
                      record=Mock(), sleep=lambda _:None)
        prepare.assert_not_called()
        publish.assert_not_called()


if __name__ == '__main__': unittest.main()
