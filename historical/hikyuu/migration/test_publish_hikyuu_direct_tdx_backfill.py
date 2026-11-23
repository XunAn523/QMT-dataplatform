"""Tests for native-TDX additional-period publication."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import publish_hikyuu_direct_tdx_backfill as target


class DirectTdxPublishTests(unittest.TestCase):
    def test_table_allowlist_is_explicit(self):
        self.assertEqual(set(target.SHADOWS), {
            'week_k', 'month_k', 'quarter_k', 'year_k',
            'min15_k', 'min30_k', 'min60_k'})
        self.assertFalse(any('factor' in name for name in target.SHADOWS))
        with self.assertRaisesRegex(ValueError, 'Unsafe'):
            target.checked_table('day_k')

    def test_source_count_contract_includes_zero_markets(self):
        item = {'source_rows_by_market': {'BJ': 1, 'SH': 2, 'SZ': 0}}
        self.assertEqual(target.source_counts(item), {'BJ': 1, 'SH': 2, 'SZ': 0})

    def test_table_counts_rejects_unknown_market(self):
        with patch.object(target, 'read_rows', return_value=[
                {'market': 'HK', 'rows': 1}]):
            with self.assertRaisesRegex(ValueError, 'Unexpected market'):
                target.table_counts(object(), 'week_k')

    def test_load_build_requires_same_plan(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as value:
            root = Path(value)
            receipt = {'plan_sha256': 'a' * 64}
            (root / 'build.json').write_text(json.dumps({
                'status': 'wrong',
                'production_writes': True,
                'plan_sha256': 'b' * 64,
            }), encoding='utf-8')
            with patch.object(target, 'CONTROL', root):
                with self.assertRaises(ValueError):
                    target.load_build(receipt)

    def test_allowed_source_issues_exclude_unencodable_rows(self):
        self.assertIn('CLOSE_ABOVE_HIGH', target.ALLOWED_SOURCE_ISSUES)
        self.assertNotIn('UNENCODABLE_OHLCV', target.ALLOWED_SOURCE_ISSUES)
        self.assertNotIn('MALFORMED_NUMERIC', target.ALLOWED_SOURCE_ISSUES)

    def test_schema_shape_ignores_uuid_but_not_column_type(self):
        one = {'tables': [{'name': 'week_k', 'uuid': 'old',
                           'engine': 'MergeTree'}],
               'columns': [{'table': 'week_k', 'name': 'market',
                            'type': 'String', 'position': 1}]}
        two = {'tables': [{'name': 'week_k', 'uuid': 'new',
                           'engine': 'MergeTree'}],
               'columns': [{'table': 'week_k', 'name': 'market',
                            'type': 'String', 'position': 1}]}
        self.assertEqual(target.schema_shape(one), target.schema_shape(two))
        two['columns'][0]['type'] = 'FixedString(2)'
        self.assertNotEqual(target.schema_shape(one), target.schema_shape(two))

    def test_schema_uuid_map_reads_snapshot(self):
        snapshot = {'tables': [
            {'name': 'week_k', 'uuid': 'one'},
            {'name': 'month_k', 'uuid': 'two'},
        ]}
        self.assertEqual(target.schema_uuid_map(snapshot), {
            'week_k': 'one', 'month_k': 'two'})

    def test_pinned_path_rejects_escape(self):
        with tempfile.TemporaryDirectory() as value:
            root = Path(value).resolve()
            self.assertEqual(target.pinned_path(root, 'week/batch.bin'),
                             root / 'week' / 'batch.bin')
            with self.assertRaisesRegex(ValueError, 'escaped'):
                target.pinned_path(root, '../outside.bin')

    def test_console_keeps_detailed_coverage_in_report_only(self):
        output = io.StringIO()
        with redirect_stdout(output):
            target.console({
                'status': 'ok',
                'periods_processed': ['WEEK'],
                'periods': {'WEEK': {'large': 'detail'}},
                'retained_source_issues': {'WEEK': {'LOW_RANGE': 1}},
                'retained_source_issue_rows': 1,
            })
        value = json.loads(output.getvalue())
        self.assertEqual(value['periods_processed'], ['WEEK'])
        self.assertEqual(value['retained_source_issue_rows'], 1)
        self.assertNotIn('periods', value)
        self.assertNotIn('retained_source_issues', value)

    def test_cleanup_drops_only_verified_empty_displaced_tables(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as value:
            root = Path(value)
            output = root / 'out'
            output.mkdir()
            periods = [
                {'name': name, 'target_table': table}
                for name, table in zip(target.PERIOD_NAMES, target.SHADOWS)]
            old = {table: 'old-' + table for table in target.SHADOWS}
            stage = {table: 'new-' + table for table in target.SHADOWS}
            plan = {'schema': {'tables': [
                {'name': table, 'uuid': uuid}
                for table, uuid in old.items()]}, 'periods': periods}
            receipt = {'plan_sha256': 'a' * 64}
            (root / 'switch.json').write_text(json.dumps({
                'status': ('HIKYUU_DIRECT_TDX_PERIODS_'
                           'PUBLISHED_AND_EXACTLY_VERIFIED'),
                'plan_sha256': receipt['plan_sha256'],
            }), encoding='utf-8')

            calls = []
            def meta(_db, names):
                if set(names) == set(target.SHADOWS.values()):
                    return {}
                table, shadow = names
                return {table: {'uuid': stage[table]},
                        shadow: {'uuid': old[table]}}

            with patch.object(target, 'CONTROL', root), patch.object(
                    target, 'plan_file', return_value=(plan, receipt, None)), patch.object(
                    target, 'load_build', return_value={'stage_uuids': stage}), patch.object(
                    target, 'reviewed_periods', return_value=periods), patch.object(
                    target, 'identity_contract'), patch.object(
                    target, 'quiet_writers'), patch.object(
                    target, 'assert_cleanup_isolated'), patch.object(
                    target, 'verify_table'), patch.object(
                    target, 'table_meta', side_effect=meta), patch.object(
                    target, 'table_rows', return_value=0), patch.object(
                    target, 'write_sql', side_effect=lambda _db, sql, _label: calls.append(sql)), patch.object(
                    target, 'client_verify', return_value=42), patch.object(
                    target, 'durable_json', side_effect=lambda path, value:
                    Path(path).write_text(json.dumps(value), encoding='utf-8')):
                result = target.cleanup(object(), {}, output)
        self.assertEqual(
            result['status'],
            'HIKYUU_DIRECT_TDX_AUXILIARIES_CLEANED_AND_VERIFIED')
        self.assertEqual(len(calls), 7)
        self.assertTrue(all(sql.startswith('DROP TABLE hku_data.') for sql in calls))
        self.assertEqual(set(result['dropped_tables']), set(target.SHADOWS.values()))


if __name__ == '__main__':
    unittest.main()
