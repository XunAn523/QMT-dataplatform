"""Tests for verified-source day_k restoration."""
import io
import json
from unittest.mock import Mock, call, patch
import unittest
import urllib.error

from restore_day_k_verified_sources import (
    DAY_SOURCE_SCAN_LIMIT, EXPECTED_ROWS, FIELDS, LIVE, SHADOW, build_batches, console,
    desired_signature, error_text, finalize, index_select, rows_by_market,
    source_scan_limit, stock_select, validate_desired_signature,
)


class DayRestoreTests(unittest.TestCase):
    def test_source_relations_use_published_qmt_and_bounded_indices(self):
        keys = [('BJ', '899050'), ('SH', '000001'), ('SZ', '399001')]
        stock, index = stock_select(), index_select(keys)
        self.assertIn('qmt_history_dev.qmt_kline_1d_raw', stock)
        self.assertIn("adjustment='none'", stock)
        self.assertIn('argMax(state,tuple(state_version,recorded_at))', stock)
        self.assertIn("date>=toDateTime('2024-03-07 00:00:00')", index)
        self.assertIn("date<toDateTime('2026-10-10 00:00:00')", index)
        self.assertEqual(index_select(keys, LIVE).count('hku_data.day_k'), 1)
        with self.assertRaises(ValueError):
            index_select(keys, 'unsafe')

    def test_desired_signature_aggregates_sources_separately_by_market(self):
        keys = [('BJ', '899050'), ('SH', '000001'), ('SZ', '399001')]

        class CaptureDB:
            def __init__(self):
                self.calls = []

            def rows(self, sql, **kwargs):
                self.calls.append((sql, kwargs))
                return [dict(market=market, rows=1, city_sum='1', sip_sum='2',
                             first='2024-03-07 00:00:00',
                             last='2026-10-09 00:00:00')
                        for market in ('BJ', 'SH', 'SZ')]

        db = CaptureDB()
        signature = desired_signature(db, keys)
        self.assertEqual(len(db.calls), 2)
        sqls = [sql for sql, _ in db.calls]
        self.assertTrue(all('UNION ALL' not in sql for sql in sqls))
        self.assertTrue(all('uniqExact' not in sql for sql in sqls))
        self.assertIn('qmt_history_dev.qmt_kline_1d_raw', sqls[0])
        self.assertIn('hku_data.day_k', sqls[1])
        self.assertEqual(db.calls[0][1],
                         {'max_rows_to_read': DAY_SOURCE_SCAN_LIMIT})
        self.assertEqual(db.calls[1][1], {})
        for item in signature.values():
            self.assertEqual((item['rows'], item['unique_keys']), (2, 2))
            self.assertEqual((item['city_sum'], item['sip_sum']), ('2', '4'))

    def test_build_batches_are_market_bounded_and_union_free(self):
        keys = [('BJ', '899050'), ('SH', '000001'), ('SZ', '399001')]
        batches = build_batches(keys)
        self.assertEqual([(kind, market) for kind, market, _ in batches], [
            ('stock', 'BJ'), ('stock', 'SH'), ('stock', 'SZ'),
            ('index', 'BJ'), ('index', 'SH'), ('index', 'SZ')])
        for kind, market, relation in batches:
            self.assertNotIn('UNION ALL', relation)
            expected = "exchange='" if kind == 'stock' else "market='"
            self.assertIn(expected + market + "'", relation)
        self.assertEqual(source_scan_limit('stock'), DAY_SOURCE_SCAN_LIMIT)
        self.assertIsNone(source_scan_limit('index'))
        with self.assertRaises(ValueError):
            source_scan_limit('unknown')

    def test_desired_signature_requires_exact_unique_rows_and_bounds(self):
        signature = {
            market: dict(rows=rows, unique_keys=rows, city_sum='1', sip_sum='2',
                         first='2024-03-07 00:00:00', last='2026-10-09 00:00:00')
            for market, rows in EXPECTED_ROWS.items()}
        validate_desired_signature(signature)
        self.assertEqual(rows_by_market(signature), EXPECTED_ROWS)
        broken = {market: dict(item) for market, item in signature.items()}
        broken['SH']['unique_keys'] -= 1
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            validate_desired_signature(broken)

    def test_fixed_identifiers_and_compact_console(self):
        self.assertEqual(FIELDS, ('market', 'code', 'date', 'open', 'high', 'low',
                                  'close', 'amount', 'volume'))
        self.assertEqual((LIVE, SHADOW), ('day_k', 'day_k_restore_20261016'))
        report = dict(status='OK', production_writes=False, mode='preflight',
                      current_fingerprint={'large': 'omitted'},
                      report_directory='/tmp/report')
        stream = io.StringIO()
        with patch('sys.stdout', stream):
            console(report)
        output = json.loads(stream.getvalue())
        self.assertNotIn('current_fingerprint', output)
        self.assertEqual(output['status'], 'OK')

    def test_clickhouse_http_error_body_is_preserved(self):
        error = urllib.error.HTTPError(
            'http://localhost', 500, 'Internal Server Error', {},
            io.BytesIO(b'Code: 241. MEMORY_LIMIT_EXCEEDED'))
        self.assertEqual(error_text(error),
                         'HTTP 500: Code: 241. MEMORY_LIMIT_EXCEEDED')

    @patch('restore_day_k_verified_sources.durable_json')
    @patch('restore_day_k_verified_sources.client_verify', return_value=12)
    @patch('restore_day_k_verified_sources.verify_index_target',
           return_value={'rows': 352276})
    @patch('restore_day_k_verified_sources.audit_daily',
           return_value={'stock_rows': 3374485})
    @patch('restore_day_k_verified_sources.table_fingerprint')
    @patch('restore_day_k_verified_sources.desired_signature')
    @patch('restore_day_k_verified_sources.quiet_writers')
    @patch('restore_day_k_verified_sources.validate_schema')
    @patch('restore_day_k_verified_sources.read_receipt')
    def test_finalize_accepts_only_completed_swap_and_does_not_write_database(
            self, read_receipt, validate_schema_mock, _quiet, desired_signature_mock,
            table_fingerprint_mock, audit_daily_mock, _index, _client, durable):
        desired = {
            market: dict(rows=rows, unique_keys=rows, city_sum='1', sip_sum='2',
                         first='2024-03-07 00:00:00', last='2026-10-09 00:00:00')
            for market, rows in EXPECTED_ROWS.items()}
        restored = {market: {name: value for name, value in item.items()
                             if name != 'unique_keys'}
                    for market, item in desired.items()}
        old = {market: dict(rows=1, city_sum='3', sip_sum='4',
                            first='2008-01-02 00:00:00',
                            last='2026-10-15 00:00:00')
               for market in ('BJ', 'SH', 'SZ')}
        plan = dict(current_uuid='old-uuid', current_fingerprint=old,
                    desired_signature=desired)
        built = dict(stage_uuid='new-uuid')
        attempt = dict(old_uuid='old-uuid', restored_uuid='new-uuid')
        read_receipt.side_effect = [plan, built, attempt]
        validate_schema_mock.side_effect = [
            {'uuid': 'new-uuid'}, {'uuid': 'old-uuid'}]
        desired_signature_mock.return_value = desired
        table_fingerprint_mock.side_effect = [restored, old]
        db = Mock()

        result = finalize(db, {}, [], '/tmp')

        self.assertEqual(result['status'], 'DAY_K_RESTORED_AND_FULLY_VERIFIED')
        self.assertFalse(result['database_writes_this_run'])
        self.assertEqual(result['restored_rows_by_market'], EXPECTED_ROWS)
        self.assertEqual(validate_schema_mock.call_args_list, [
            call(db, LIVE, 'new-uuid'), call(db, SHADOW, 'old-uuid')])
        audit_daily_mock.assert_called_once_with(
            db, unittest.mock.ANY, source_scan_limit=DAY_SOURCE_SCAN_LIMIT)
        db.request.assert_not_called()
        durable.assert_called_once()

    @patch('restore_day_k_verified_sources.read_receipt')
    def test_finalize_rejects_attempt_uuid_mismatch_before_database_access(
            self, read_receipt):
        read_receipt.side_effect = [
            {'current_uuid': 'old', 'current_fingerprint': {},
             'desired_signature': {}},
            {'stage_uuid': 'new'},
            {'old_uuid': 'wrong', 'restored_uuid': 'new'},
        ]
        db = Mock()
        with self.assertRaisesRegex(ValueError, 'UUIDs differ'):
            finalize(db, {}, [], '/tmp')
        db.assert_not_called()


if __name__ == '__main__':
    unittest.main()
