"""Index target preflight uses only scoped, read-only queries."""
import unittest
from unittest.mock import patch

from audit_index_target_scope import DAY_COLUMNS, audit, target_filter
from import_first_minute_day import COLUMNS


class FakeDB:
    def __init__(self):
        self.queries = []

    def rows(self, sql, *, target_scan=False):
        self.queries.append((sql, target_scan))
        if 'FROM system.tables' in sql:
            return [dict(engine='MergeTree', uuid='pinned-table-uuid',
                         create_table_query='ORDER BY (market, code, date)')]
        if 'FROM system.columns' in sql:
            columns = DAY_COLUMNS if "`table`='day_k'" in sql else COLUMNS
            return [dict(name=name, type=kind) for name, kind in columns]
        if 'FROM system.mutations' in sql:
            return [dict(n=0)]
        return []


class TargetScopeTests(unittest.TestCase):
    def test_only_pinned_index_keys_are_queried(self):
        db = FakeDB()
        with patch('audit_index_target_scope.source_identity',
                   return_value=([('SH', '000001'), ('SZ', '399001')], 'scope-hash')):
            report = audit(db)
        self.assertEqual(report['identity_sha256'], 'scope-hash')
        self.assertEqual(report['schema_errors'], {})
        self.assertEqual(set(report['tables']), {'day_k', 'min_k', 'min5_k'})
        self.assertEqual(report['tables']['day_k']['by_market']['SH']['rows'], 0)
        self.assertTrue(all(sql.startswith('SELECT ') for sql, _ in db.queries))
        scoped = [(sql, target_scan) for sql, target_scan in db.queries
                  if 'FROM hku_data.' in sql]
        self.assertEqual([target_scan for _, target_scan in scoped], [False, True, True])
        self.assertTrue(all("('SH','000001'),('SZ','399001')" in sql for sql, _ in scoped))

    def test_invalid_identity_cannot_enter_sql(self):
        with self.assertRaisesRegex(ValueError, 'Unsafe'):
            target_filter([('SH', "000001'); DROP TABLE x")])

    def test_schema_difference_is_reported_with_actual_definition(self):
        db = FakeDB()
        original = db.rows

        def changed(sql, *, target_scan=False):
            if 'FROM system.columns' in sql:
                return [dict(name='unexpected', type='String')]
            return original(sql, target_scan=target_scan)

        db.rows = changed
        with patch('audit_index_target_scope.source_identity',
                   return_value=([('SH', '000001')], 'scope-hash')):
            report = audit(db)
        self.assertEqual(report['status'], 'INDEX_TARGET_SCOPE_SCHEMA_DIFFERENCE_NO_WRITES')
        self.assertEqual(report['schema_errors']['day_k']['errors'], ['columns'])


if __name__ == '__main__':
    unittest.main()
