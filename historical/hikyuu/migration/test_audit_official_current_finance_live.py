"""A live current-finance audit must distinguish missing and stale rows."""
import unittest
from unittest.mock import Mock

from audit_official_current_finance_live import (
    compare_source, desired_target, IdentityProgressAPI, SourceSnapshotSink,
    validate_identity_mismatches)


class CurrentFinanceLiveAuditTest(unittest.TestCase):
    def test_timeout_reconnects_and_counts_one_logical_response(self):
        old = Mock()
        old.get_finance_info.side_effect = TimeoutError('timed out')
        new = Mock()
        new.get_finance_info.return_value = dict(code='000001')
        wrapper = IdentityProgressAPI(old, reconnect=lambda: new, retry_delay=0)
        self.assertEqual(wrapper.get_finance_info(0, '000001'), dict(code='000001'))
        self.assertEqual((wrapper.calls, wrapper.attempts, wrapper.nonempty), (1, 2, 1))
        old.disconnect.assert_called_once()
        self.assertEqual(wrapper.source_failures, [])

    def test_reconnect_timeouts_are_bounded_and_recorded(self):
        api = Mock()
        api.get_finance_info.side_effect = TimeoutError('timed out')
        reconnect = Mock(side_effect=TimeoutError('connect timed out'))
        wrapper = IdentityProgressAPI(api, reconnect=reconnect, retry_delay=0)
        with self.assertRaises(TimeoutError):
            wrapper.get_finance_info(0, '000001')
        self.assertEqual(reconnect.call_count, 4)
        self.assertEqual(wrapper.attempts, 5)
        self.assertEqual(wrapper.nonempty, 0)
        self.assertEqual(wrapper.source_failures[0]['requested_code'], '000001')

    def test_exhausted_security_is_isolated_and_next_uses_new_connection(self):
        api = Mock()
        api.get_finance_info.side_effect = TimeoutError('timed out')
        recovered = Mock()
        recovered.get_finance_info.return_value = dict(code='000002')
        reconnect = Mock(side_effect=[TimeoutError('offline'), recovered])
        wrapper = IdentityProgressAPI(api, reconnect=reconnect, retry_delay=0,
                                      max_attempts=2, isolate_failures=True)
        self.assertIsNone(wrapper.get_finance_info(0, '000001'))
        self.assertEqual(wrapper.source_failures[0]['requested_code'], '000001')
        self.assertEqual(wrapper.get_finance_info(0, '000002'), dict(code='000002'))
        self.assertEqual(wrapper.calls, 2)
        self.assertEqual(wrapper.nonempty, 1)

    def test_market_circuit_bounds_repeated_network_outage(self):
        api = Mock()
        api.get_finance_info.side_effect = TimeoutError('offline')
        reconnect = Mock(side_effect=TimeoutError('offline'))
        wrapper = IdentityProgressAPI(api, reconnect=reconnect, retry_delay=0,
                                      max_attempts=1, isolate_failures=True)
        for code in ('000001', '000002', '000003', '000004'):
            self.assertIsNone(wrapper.get_finance_info(0, code))
        self.assertEqual(wrapper.attempts, 3)
        self.assertEqual(wrapper.source_failures[-1]['error_type'], 'CIRCUIT_OPEN')
        self.assertEqual(wrapper.source_failures[-1]['attempts'], 0)

    def test_semantic_error_is_not_retried(self):
        api = Mock()
        api.get_finance_info.side_effect = ValueError('bad payload')
        reconnect = Mock()
        wrapper = IdentityProgressAPI(api, reconnect=reconnect, retry_delay=0)
        with self.assertRaisesRegex(ValueError, 'bad payload'):
            wrapper.get_finance_info(0, '000001')
        reconnect.assert_not_called()

    def test_importer_swallowing_timeout_cannot_hide_failed_security(self):
        api = Mock()
        api.get_finance_info.side_effect = [dict(code='\x00' * 6), TimeoutError()]
        broken = Mock()
        broken.get_finance_info.side_effect = TimeoutError()
        wrapper = IdentityProgressAPI(api, reconnect=lambda: broken, retry_delay=0)
        # The installed official importer catches exceptions and returns None.
        try:
            wrapper.get_finance_info(0, '000001')
        except TimeoutError:
            importer_result = None
        self.assertIsNone(importer_result)
        self.assertEqual(wrapper.attempts, 5)
        self.assertEqual(wrapper.nonempty, 0)
        self.assertEqual(len(wrapper.source_failures), 1)
        self.assertEqual(wrapper.identity_mismatches, [])

    def test_retries_transient_null_identity_response(self):
        class FakeAPI:
            def __init__(self):
                self.responses = [dict(code='\x00' * 6),
                                  dict(code='601059', updated_date=20261016)]

            def get_finance_info(self, market, code):
                return self.responses.pop(0)

        wrapper = IdentityProgressAPI(FakeAPI(), retry_delay=0)
        result = wrapper.get_finance_info(1, '601059')
        self.assertEqual(result['code'], '601059')
        self.assertEqual(wrapper.calls, 1)
        self.assertEqual(wrapper.attempts, 2)
        self.assertEqual(wrapper.retries, 1)
        self.assertEqual(wrapper.identity_mismatches, [])

    def test_records_source_code_mismatch(self):
        class FakeAPI:
            def get_finance_info(self, market, code):
                return dict(code='OTHER')

        wrapper = IdentityProgressAPI(FakeAPI(), retry_delay=0)
        wrapper.get_finance_info(1, '600000')
        self.assertEqual(wrapper.identity_mismatches[0]['requested_code'], '600000')
        self.assertEqual(wrapper.attempts, 5)

    def test_does_not_retry_an_ordinary_empty_finance_response(self):
        class FakeAPI:
            def get_finance_info(self, market, code):
                return None

        wrapper = IdentityProgressAPI(FakeAPI(), retry_delay=0)
        self.assertIsNone(wrapper.get_finance_info(1, '600000'))
        self.assertEqual(wrapper.calls, 1)
        self.assertEqual(wrapper.attempts, 1)
        self.assertEqual(wrapper.retries, 0)

    def test_retries_identity_mismatch_on_one_fresh_connection(self):
        class NullAPI:
            def get_finance_info(self, market, code):
                return dict(code='\x00' * 6)

        class CorrectAPI:
            def get_finance_info(self, market, code):
                return dict(code=code, updated_date=20261016)

        replacements = []
        def reconnect():
            value = CorrectAPI()
            replacements.append(value)
            return value

        wrapper = IdentityProgressAPI(
            NullAPI(), retry_delay=0, reconnect=reconnect)
        result = wrapper.get_finance_info(1, '601059')
        self.assertEqual(result['code'], '601059')
        self.assertEqual(wrapper.attempts, 3)
        self.assertEqual(wrapper.reconnects, 1)
        self.assertEqual(len(replacements), 1)
        self.assertEqual(wrapper.identity_mismatches, [])

    def test_snapshot_sink_bypasses_existing_target_identity(self):
        class FakeDB:
            def rows(self, query):
                if query.startswith('SELECT code FROM hku_base.stock'):
                    return [dict(code='600000')]
                raise AssertionError('Finance target must not be queried: ' + query)

        sink = SourceSnapshotSink(FakeDB())
        self.assertEqual(sink.query("select updated_date from hku_base.stkfinance "
                                    "where market='SH' and code='600000' "
                                    "and updated_date=20261014").result_rows, [])
        self.assertEqual(sink.query('SELECT code FROM hku_base.stock').result_rows,
                         [('600000',)])

    def test_classifies_exact_changed_and_missing_source(self):
        source = [
            dict(market='SH', code='600000', updated_date=20261014, value=1.0),
            dict(market='SZ', code='000001', updated_date=20261014, value=2.0),
            dict(market='BJ', code='920030', updated_date=20261014, value=3.0),
        ]
        target = [
            dict(market='SH', code='600000', updated_date=20261014, value=1.0),
            dict(market='SZ', code='000001', updated_date=20261014, value=9.0),
        ]
        result = compare_source(source, target)
        self.assertEqual(result['exact_source_rows'], 1)
        self.assertEqual(result['missing_source_rows'], 1)
        self.assertEqual(result['changed_source_rows'], 1)
        self.assertEqual(result['changed_valid_date_rows'], 1)
        self.assertEqual(result['changed_invalid_date_rows'], 0)

    def test_holds_missing_zero_date_finance(self):
        result = compare_source([dict(market='BJ', code='899050', updated_date=0)], [])
        self.assertEqual(result['missing_valid_date_rows'], 0)
        self.assertEqual(result['missing_invalid_date_rows'], 1)

    def test_only_null_index_identity_mismatches_are_held(self):
        stocks = [dict(market='SZ', code='970070', type=2)]
        rows = [dict(requested_market=0, requested_code='970070',
                     returned_code='\x00' * 6)]
        self.assertEqual(validate_identity_mismatches(rows, stocks), [dict(
            market='SZ', code='970070', stock_type=2,
            reason='NULL_INDEX_RESPONSE')])
        rows[0]['returned_code'] = '000001'
        with self.assertRaisesRegex(ValueError, 'Unexpected'):
            validate_identity_mismatches(rows, stocks)

    def test_null_equity_response_only_holds_existing_valid_target(self):
        stocks = [dict(market='SH', code='601059', type=1)]
        rows = [dict(requested_market=1, requested_code='601059',
                     returned_code='\x00' * 6, attempts=5)]
        target = [dict(market='SH', code='601059', updated_date=20261016)]
        self.assertEqual(
            validate_identity_mismatches(rows, stocks, target),
            [dict(market='SH', code='601059', stock_type=1,
                  reason='NULL_SOURCE_RESPONSE_TARGET_RETAINED')])
        with self.assertRaisesRegex(ValueError, 'Unexpected'):
            validate_identity_mismatches(rows, stocks, [])

    def test_valid_source_replaces_same_key_and_invalid_source_is_held(self):
        target = [
            dict(market='SH', code='600000', updated_date=20261014, value=1.0),
            dict(market='SH', code='000001', updated_date=0, value=2.0),
            dict(market='SH', code='600001', updated_date=20250930, value=3.0),
        ]
        source = [
            dict(market='SH', code='600000', updated_date=20261014, value=9.0),
            dict(market='SH', code='000001', updated_date=0, value=8.0),
            dict(market='SZ', code='000002', updated_date=20261015, value=4.0),
        ]
        desired = desired_target(source, target)
        by_key = {(row['market'], row['code'], row['updated_date']): row
                  for row in desired}
        self.assertEqual(by_key[('SH', '600000', 20261014)]['value'], 9.0)
        self.assertEqual(by_key[('SH', '000001', 0)]['value'], 2.0)
        self.assertIn(('SH', '600001', 20250930), by_key)
        self.assertIn(('SZ', '000002', 20261015), by_key)


if __name__ == '__main__':
    unittest.main()
