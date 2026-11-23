"""Tests for the complete read-only Hikyuu database inventory."""
import unittest

from audit_hikyuu_database_inventory import (
    FORMAL, assess, auxiliary_by_role, normalized_scope, scope_query, table_role,
)


class DatabaseInventoryTests(unittest.TestCase):
    def test_formal_catalog_covers_all_hikyuu_tables(self):
        self.assertEqual(len(FORMAL['hku_base']), 13)
        self.assertEqual(len(FORMAL['hku_data']), 14)
        self.assertIn('timeline', FORMAL['hku_data'])
        self.assertIn('historyfinancefield', FORMAL['hku_base'])

    def test_scope_query_is_bounded_to_catalog_identifiers(self):
        columns = [
            {'name': 'market'}, {'name': 'code'}, {'name': 'date'},
        ]
        sql = scope_query('hku_data', 'day_k', columns)
        self.assertIn('FROM hku_data.day_k', sql)
        self.assertIn('uniqExact(code)', sql)
        self.assertIn('toString(min(`date`))', sql)
        self.assertTrue(sql.endswith('GROUP BY market ORDER BY market'))
        with self.assertRaisesRegex(ValueError, 'identifier'):
            scope_query('hku_data', 'day_k; DROP TABLE x', columns)
        self.assertRegex(
            scope_query('hku_data', 'min_k', columns),
            r'\bhku_data[.]min_k\b')
        self.assertRegex(
            scope_query('hku_data', 'min5_k', columns),
            r'\bhku_data[.]min5_k\b')

    def test_empty_scope_replaces_default_dates_with_null(self):
        rows = normalized_scope([{
            'rows': '0', 'date_first': '1970-01-01 08:00:00',
            'date_last': '1970-01-01 08:00:00',
        }])
        self.assertEqual(rows, [{
            'rows': 0, 'date_first': None, 'date_last': None,
        }])

    def test_auxiliary_roles_are_explicit(self):
        self.assertEqual(table_role(
            'hku_data', 'day_k_restore_20261016'), 'INCIDENT_BACKUP')
        self.assertEqual(table_role(
            'hku_data', 'index_min1_stage_20261016'), 'STAGING')
        self.assertEqual(table_role(
            'hku_base', 'historyfinance_v'), 'VIEW')
        self.assertEqual(table_role(
            'hku_data', 'factor_day'), 'FACTOR_AUXILIARY')
        self.assertEqual(table_role('hku_data', 'mystery'), 'AUXILIARY_UNKNOWN')

    def test_assessment_reports_empty_direct_query_tables(self):
        details = {
            'hku_data.day_k': {'rows': 3726761,
                               'date': {'first': '2024-03-07 00:00:00',
                                        'last': '2026-10-09 00:00:00'}},
            'hku_data.min_k': {'rows': 896564924,
                               'date': {'first': '2024-03-07 09:30:00',
                                        'last': '2026-10-09 15:00:00'}},
            'hku_data.min5_k': {'rows': 178704416,
                                'date': {'first': '2024-03-07 09:35:00',
                                         'last': '2026-10-09 15:00:00'}},
            'hku_data.week_k': {'rows': 0},
            'hku_data.timeline': {'rows': 0},
        }
        impacts = assess(details, [], {}, [], [], {
            'day_k': {'rows': 0}, 'min_k': {'rows': 0},
            'min5_k': {'rows': 0}})
        scopes = {item['scope'] for item in impacts}
        self.assertIn('additional K-line tables', scopes)
        self.assertIn('intraday detail', scopes)
        self.assertIn('fund K-lines', scopes)

    def test_assessment_marks_factor_storage_as_external_scope(self):
        impacts = assess(
            {'hku_data.day_k': {'rows': 3726761}}, [], {},
            [{'table': 'hku_data.factor_day', 'rows': 5800359,
              'role': 'FACTOR_AUXILIARY'}], [], {})
        factor = [item for item in impacts
                  if item['scope'] == 'external factor storage']
        self.assertEqual(len(factor), 1)
        self.assertEqual(factor[0]['severity'], 'LOW')

    def test_auxiliary_console_summary_limits_examples(self):
        summary = auxiliary_by_role([
            {'role': 'STAGING', 'table': f'hku_data.stage_{n}', 'rows': n}
            for n in range(5)
        ])
        self.assertEqual(summary['STAGING']['tables'], 5)
        self.assertEqual(summary['STAGING']['rows'], 10)
        self.assertEqual(len(summary['STAGING']['examples']), 3)


if __name__ == '__main__':
    unittest.main()
