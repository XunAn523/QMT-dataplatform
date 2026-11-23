"""A current-finance audit must reject a target with altered values."""
import unittest

from audit_current_finance_target import audit, summarize_diff, COLUMNS_SQL, DDL_SQL, TARGET_SQL


class FakeDB:
    def __init__(self, actual):
        self.actual = actual

    def rows(self, query):
        if query == COLUMNS_SQL:
            return [{'name': str(i)} for i in range(37)]
        if query == DDL_SQL:
            return [{'engine': 'MergeTree'}]
        if query == TARGET_SQL:
            return self.actual
        if 'system.mutations' in query:
            return [{'n': 0}]
        raise AssertionError(query)


class CurrentFinanceTargetAuditTest(unittest.TestCase):
    def test_rejects_altered_finance_value(self):
        expected = [{'market': 'SH', 'code': '600000', 'updated_date': 20261001,
                     'zongguben': 1.0}]
        actual = [{'market': 'SH', 'code': '600000', 'updated_date': 20261001,
                   'zongguben': 2.0}]
        with self.assertRaisesRegex(ValueError, 'differs'):
            audit(FakeDB(actual), expected)

    def test_reports_key_and_field_differences(self):
        source = [{'market': 'SH', 'code': '600000', 'updated_date': 20261001,
                   'zongguben': 1.0}]
        target = [{'market': 'SH', 'code': '600000', 'updated_date': 20261001,
                   'zongguben': 2.0},
                  {'market': 'SZ', 'code': '000001', 'updated_date': 20261001,
                   'zongguben': 3.0}]
        diff = summarize_diff(source, target)
        self.assertEqual(diff['changed_keys'], 1)
        self.assertEqual(diff['changed_examples'][0]['fields'], ['zongguben'])
        self.assertEqual(diff['extra_keys'], 1)


if __name__ == '__main__':
    unittest.main()
