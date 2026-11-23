import unittest
from unittest.mock import Mock, patch
from audit_official_weight_source import ProgressAPI


class RetryTests(unittest.TestCase):
    @patch('audit_official_weight_source.time.sleep')
    def test_timeout_retries_same_symbol_on_new_socket(self, sleep):
        old, fresh = Mock(), Mock()
        old.get_xdxr_info.side_effect = TimeoutError('timed out')
        fresh.get_xdxr_info.return_value = [{'year': 2026}]
        factory = Mock(return_value=fresh)
        wrapper = ProgressAPI(old, factory)
        self.assertEqual(wrapper.get_xdxr_info(1, '600000'), [{'year': 2026}])
        old.disconnect.assert_called_once()
        fresh.get_xdxr_info.assert_called_once_with(1, '600000')
        self.assertEqual((wrapper.calls, wrapper.attempts, wrapper.retries), (1, 2, 1))

    @patch('audit_official_weight_source.time.sleep')
    def test_missing_response_never_becomes_empty_history(self, sleep):
        clients = [Mock() for _ in range(3)]
        for client in clients:
            client.get_xdxr_info.return_value = None
        factory = Mock(side_effect=clients[1:])
        wrapper = ProgressAPI(clients[0], factory)
        with self.assertRaises(ConnectionError):
            wrapper.get_xdxr_info(1, '600000')
        self.assertEqual(wrapper.attempts, 3)
        self.assertEqual(wrapper.calls, 0)
        self.assertEqual(len(wrapper.source_failures), 3)

    def test_valid_empty_response_and_nontransient_error_are_not_retried(self):
        api, factory = Mock(), Mock()
        api.get_xdxr_info.return_value = []
        wrapper = ProgressAPI(api, factory)
        self.assertEqual(wrapper.get_xdxr_info(1, '600000'), [])
        api.get_xdxr_info.side_effect = ValueError('invalid packet')
        with self.assertRaises(ValueError):
            wrapper.get_xdxr_info(1, '600001')
        factory.assert_not_called()

    @patch('audit_official_weight_source.time.sleep')
    def test_reconnect_failure_is_bounded(self, sleep):
        api = Mock()
        api.get_xdxr_info.side_effect = TimeoutError()
        factory = Mock(side_effect=ConnectionError())
        wrapper = ProgressAPI(api, factory)
        with self.assertRaises(ConnectionError):
            wrapper.get_xdxr_info(1, '600000')
        self.assertEqual(factory.call_count, 2)

    @patch('audit_official_weight_source.time.sleep')
    def test_failed_security_isolated_then_next_security_reconnects(self, sleep):
        api = Mock()
        api.get_xdxr_info.side_effect = TimeoutError()
        fresh = Mock()
        fresh.get_xdxr_info.return_value = [{'year': 2026}]
        factory = Mock(side_effect=[TimeoutError(), TimeoutError(), fresh])
        wrapper = ProgressAPI(api, factory, isolate_failures=True)
        self.assertIsNone(wrapper.get_xdxr_info(1, '600000'))
        self.assertEqual(wrapper.exhausted_failures[0]['requested_code'], '600000')
        self.assertEqual(wrapper.get_xdxr_info(1, '600001'), [{'year': 2026}])
        self.assertEqual(wrapper.calls, 2)

    @patch('audit_official_weight_source.time.sleep')
    def test_market_circuit_bounds_repeated_network_outage(self, sleep):
        api = Mock()
        api.get_xdxr_info.side_effect = TimeoutError('offline')
        factory = Mock(side_effect=TimeoutError('offline'))
        wrapper = ProgressAPI(api, factory, isolate_failures=True)
        for code in ('600000', '600001', '600002', '600003'):
            self.assertIsNone(wrapper.get_xdxr_info(1, code))
        self.assertEqual(wrapper.attempts, 9)
        self.assertEqual(wrapper.calls, 4)
        self.assertEqual(wrapper.exhausted_failures[-1]['error_type'], 'CIRCUIT_OPEN')
        self.assertEqual(wrapper.exhausted_failures[-1]['attempts'], 0)


if __name__ == '__main__':
    unittest.main()
