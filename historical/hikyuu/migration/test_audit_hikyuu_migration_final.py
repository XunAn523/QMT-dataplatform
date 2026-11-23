"""Final Hikyuu migration audit tests."""
import datetime as dt
import io
import json
from unittest.mock import Mock, patch
import unittest

from audit_cross_account_availability import EXPECTED
from audit_daily_completion import INDEX_ROWS as DAY_INDEX_ROWS
from audit_hikyuu_migration_final import (
    DAY_UUID, FIRST, LAST, SOURCE_SCAN_LIMIT, audit_stock_receipts,
    audit_tdx_only_indices, console, expected_day_uuid,
    historical_index_digest, verify_market_hashes,
)
from audit_minute_completion import INDEX_ROWS as MINUTE_INDEX_ROWS


class FinalHikyuuMigrationAuditTests(unittest.TestCase):
    def test_final_table_totals_include_stock_and_indices(self):
        self.assertEqual(sum(EXPECTED['hku_data.day_k'].values()), 3726761)
        self.assertEqual(sum(EXPECTED['hku_data.min_k'].values()), 896564924)
        self.assertEqual(sum(EXPECTED['hku_data.min5_k'].values()), 178704416)
        self.assertEqual(DAY_INDEX_ROWS, 352276)
        self.assertEqual(MINUTE_INDEX_ROWS,
                         {'1m': 83395983, '5m': 16741019})

    def test_market_hash_verification_checks_all_markets(self):
        keys = [('BJ', '899050'), ('SH', '000001'), ('SZ', '399001')]
        expected_rows = {'BJ': 1, 'SH': 2, 'SZ': 3}
        expected_hashes = {'BJ': 'b', 'SH': 's', 'SZ': 'z'}

        def digest(_db, table, selected):
            market = selected[0][0]
            rows = expected_rows[market]
            return rows, rows * 37, expected_hashes[market]

        result = verify_market_hashes(
            Mock(), 'min_k', keys, expected_rows, expected_hashes, 37, digest)
        self.assertEqual({market: value['rows'] for market, value in result.items()},
                         expected_rows)

    @patch('audit_hikyuu_migration_final.rowbinary_query')
    def test_historical_index_digest_excludes_daily_increment(self, query):
        query.return_value = {'bytes': 92, 'sha256': 'digest'}
        result = historical_index_digest(
            Mock(), 'min_k', [('SH', '000001')], 46)
        self.assertEqual(result, (2, 92, 'digest'))
        sql = query.call_args.args[1]
        self.assertIn("date<toDateTime('2026-10-10 00:00:00')", sql)
        self.assertIn("('SH','000001')", sql)

    def test_compact_console_omits_full_hash_details(self):
        report = dict(status='OK', production_writes=False,
                      operator_login='chenhao', table_rows={'x': 1},
                      index_kline={'large': 'omitted'},
                      daily_release=dict(
                          through='2026-10-16', dates=5, verified_steps=30,
                          periods={
                              'DAY': {'stock_rows': 10, 'index_rows': 2,
                                      'stock_rows_by_market': {'SH': 10}},
                              'WEEK': {'stock_rows': 0, 'index_rows': 0}}),
                      report_directory='/tmp/run')
        stream = io.StringIO()
        with patch('sys.stdout', stream):
            console(report)
        output = json.loads(stream.getvalue())
        self.assertNotIn('index_kline', output)
        self.assertEqual(output['table_rows'], {'x': 1})
        self.assertEqual(output['daily_release']['periods'], {
            'DAY': {'stock_rows': 10, 'index_rows': 2}})

    def test_day_uuid_uses_only_completed_restore_receipt(self):
        with patch('audit_hikyuu_migration_final.load_tdx_equity_repair',
                   return_value=None), \
                patch('audit_hikyuu_migration_final.Path.exists',
                      return_value=False):
            self.assertEqual(expected_day_uuid(), DAY_UUID)
        complete = dict(status='DAY_K_RESTORED_AND_FULLY_VERIFIED',
                        production_writes=True, backup_uuid=DAY_UUID,
                        restored_uuid='new-uuid')
        with patch('audit_hikyuu_migration_final.load_tdx_equity_repair',
                   return_value=None), \
                patch('audit_hikyuu_migration_final.Path.exists',
                      return_value=True), \
                patch('audit_hikyuu_migration_final.Path.read_text',
                      return_value=json.dumps(complete)):
            self.assertEqual(expected_day_uuid(), 'new-uuid')

    @patch('audit_hikyuu_migration_final.load_tdx_equity_repair')
    def test_day_uuid_prefers_completed_tdx_repair(self, load_repair):
        load_repair.return_value = {
            'receipt': {'live_uuids': {'day_k': 'tdx-repair-uuid'}}}
        self.assertEqual(expected_day_uuid(), 'tdx-repair-uuid')

    @patch('audit_hikyuu_migration_final.replacement_receipt')
    def test_day_uuid_prefers_full_index_replacement(self, replacement):
        replacement.return_value = {
            'receipt': {'live_uuids': {'day_k': 'index-replacement-uuid'}}}
        self.assertEqual(expected_day_uuid(), 'index-replacement-uuid')

    @patch('audit_hikyuu_migration_final.validate_min5_table')
    @patch('audit_hikyuu_migration_final.validate_min1_table')
    @patch('audit_hikyuu_migration_final.validate_day')
    @patch('audit_hikyuu_migration_final.replacement_baseline_digest')
    @patch('audit_hikyuu_migration_final.replacement_baseline_stats')
    @patch('audit_hikyuu_migration_final.replacement_index_scope_stats')
    def test_full_tdx_index_audit_hashes_every_period_and_market(
            self, full, baseline, digest, _day, _min1, _min5):
        markets = ('BJ', 'SH', 'SZ')
        full.return_value = {
            market: {'rows': 1, 'unique_keys': 1} for market in markets}
        baseline.return_value = {
            market: {'rows': 1, 'unique_keys': 1} for market in markets}
        digest.return_value = {'bytes': 46, 'sha256': 'a' * 64}
        periods = []
        receipt_periods = {}
        for name, table in (('DAY', 'day_k'), ('1MIN', 'min_k'),
                            ('5MIN', 'min5_k')):
            width = 44 if name == 'DAY' else 46
            market_hash = {market: {'rows': 1, 'bytes': width,
                                     'sha256': 'a' * 64}
                           for market in markets}
            item = {
                'name': name, 'target_table': table, 'source_rows': 3,
                'source_rows_by_market': {market: 1 for market in markets},
                'market_rowbinary': market_hash, 'source_identities_with_rows': 3,
                'source_empty_identities': 572, 'skipped_invalid_rows': 0,
                'retained_1500_exceptions': 0,
            }
            periods.append(item)
            receipt_periods[name] = {
                key: item[key] for key in (
                    'target_table', 'source_rows', 'source_rows_by_market',
                    'market_rowbinary')}
        replacement = {
            'plan': {'periods': periods},
            'receipt': {'periods': receipt_periods,
                        'captured_through': '2026-10-16',
                        'live_uuids': {table: table + '-uuid' for table in
                                       ('day_k', 'min_k', 'min5_k')}}}
        # DAY has a different fixed-width encoding than minute tables.
        digest.side_effect = lambda _db, table, _market, _keys, _cutoff: {
            'bytes': 44 if table == 'day_k' else 46, 'sha256': 'a' * 64}
        release = {'releases': []}
        result = audit_tdx_only_indices(
            Mock(), [('SH', '000001')], replacement, release)
        self.assertEqual(result['DAY']['rows'], 3)
        self.assertEqual(digest.call_count, 9)

    @patch('audit_hikyuu_migration_final.minute_receipt_totals')
    @patch('audit_hikyuu_migration_final.receipt_totals')
    def test_stock_source_queries_use_reviewed_large_read_limit(
            self, receipt_totals_mock, minute_receipt_totals_mock):
        days = {(FIRST + dt.timedelta(days=offset)).isoformat()
                for offset in range(626)} | {LAST.isoformat()}
        receipt_totals_mock.return_value = {day: 1 for day in days}
        minute_receipt_totals_mock.side_effect = [(days, 20), (days, 30)]
        source = Mock()
        source.rows.side_effect = [
            [{'day': day, 'rows': 1} for day in sorted(days)],
            [{'day': day} for day in sorted(days)],
        ]
        index_rows = {'DAY': DAY_INDEX_ROWS, '1MIN': 2, '5MIN': 3}
        table_rows = {
            'hku_data.day_k': len(days) + DAY_INDEX_ROWS,
            'hku_data.min_k': 22,
            'hku_data.min5_k': 33,
        }

        result = audit_stock_receipts(source, table_rows, index_rows)

        self.assertEqual(result['DAY']['rows'], len(days))
        self.assertEqual(
            [item.kwargs for item in source.rows.call_args_list],
            [{'max_rows_to_read': SOURCE_SCAN_LIMIT},
             {'max_rows_to_read': SOURCE_SCAN_LIMIT}])

    @patch('audit_hikyuu_migration_final.minute_receipt_totals')
    @patch('audit_hikyuu_migration_final.receipt_totals')
    def test_stock_receipts_add_accepted_daily_rows(
            self, receipt_totals_mock, minute_receipt_totals_mock):
        days = {(FIRST + dt.timedelta(days=offset)).isoformat()
                for offset in range(626)} | {LAST.isoformat()}
        receipt_totals_mock.return_value = {day: 1 for day in days}
        minute_receipt_totals_mock.side_effect = [(days, 20), (days, 30)]
        source = Mock()
        source.rows.side_effect = [
            [{'day': day, 'rows': 1} for day in sorted(days)],
            [{'day': day} for day in sorted(days)]]
        daily = {
            'DAY': {'stock_rows': 10},
            '1MIN': {'stock_rows': 20},
            '5MIN': {'stock_rows': 30}}
        index = {'DAY': 2, '1MIN': 4, '5MIN': 6}
        tables = {
            'hku_data.day_k': len(days) + 10 + 2,
            'hku_data.min_k': 20 + 20 + 4,
            'hku_data.min5_k': 30 + 30 + 6}
        result = audit_stock_receipts(source, tables, index, daily)
        self.assertEqual(result['DAY']['rows'], len(days) + 10)
        self.assertEqual(result['1MIN']['rows'], 40)
        self.assertEqual(result['5MIN']['rows'], 60)

    @patch('audit_hikyuu_migration_final.minute_receipt_totals')
    @patch('audit_hikyuu_migration_final.receipt_totals')
    def test_fund_rows_are_not_counted_as_equity_history(self, daily_receipts, minute_receipts):
        days={(FIRST+dt.timedelta(days=offset)).isoformat() for offset in range(626)}|{LAST.isoformat()}
        daily_receipts.return_value={day:1 for day in days}
        minute_receipts.side_effect=[(days,20),(days,30)]
        source=Mock()
        source.rows.side_effect=[[dict(day=day,rows=1) for day in sorted(days)],
                                 [dict(day=day) for day in sorted(days)]]
        funds={'DAY':100,'1MIN':200,'5MIN':300}
        indices={'DAY':2,'1MIN':4,'5MIN':6}
        tables={'hku_data.day_k':len(days)+102,'hku_data.min_k':224,'hku_data.min5_k':336}
        result=audit_stock_receipts(source,tables,indices,fund_rows=funds)
        self.assertEqual({name:value['rows'] for name,value in result.items()},
                         {'DAY':627,'1MIN':20,'5MIN':30})


if __name__ == '__main__':
    unittest.main()
