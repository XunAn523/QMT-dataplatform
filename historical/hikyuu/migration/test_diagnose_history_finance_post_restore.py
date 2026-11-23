"""Post-restore historyfinance diagnosis stays bounded and read-only."""
from collections import Counter
import unittest

from diagnose_history_finance_post_restore import (
    LATEST_PARTS, PENDING_MUTATIONS, POST_RESTORE_OPERATIONS, examples, safe_rows,
)


class FakeDB:
    def __init__(self):
        self.calls = []

    def rows(self, sql, **kwargs):
        self.calls.append((sql, kwargs))
        if not sql.startswith('SELECT '):
            raise AssertionError('Diagnosis issued a non-read query')
        return []


class PostRestoreHistoryFinanceDiagnosisTests(unittest.TestCase):
    def test_examples_are_limited_to_three(self):
        rows = Counter({('SH', str(code).zfill(6), 20150301, 20141231,
                         2336, str(code)): 1 for code in range(5)})
        self.assertEqual(len(examples(rows)), 3)

    def test_metadata_queries_are_read_only_and_bounded(self):
        db = FakeDB()
        self.assertEqual(safe_rows(db, POST_RESTORE_OPERATIONS,
                                   max_rows_to_read=50000000), {'rows': []})
        self.assertEqual(safe_rows(db, PENDING_MUTATIONS), {'rows': []})
        self.assertEqual(safe_rows(db, LATEST_PARTS), {'rows': []})
        self.assertTrue(all(sql.startswith('SELECT ') for sql, _ in db.calls))
        self.assertIn("query_kind NOT IN ('Select','Show','Explain')",
                      POST_RESTORE_OPERATIONS)
        self.assertIn('LIMIT 3', PENDING_MUTATIONS)
        self.assertIn('LIMIT 3', LATEST_PARTS)


if __name__ == '__main__':
    unittest.main()
