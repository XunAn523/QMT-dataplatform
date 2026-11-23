"""The history-finance activity probe stays read-only and reports SQL errors."""
from io import BytesIO
from urllib.error import HTTPError
import unittest

from inspect_history_finance_activity import (
    DROP_DETAILS, LOG_COLUMNS, RECENT_OPERATIONS, RECENT_WRITES, inspect, read,
)


class FakeDB:
    def __init__(self, columns):
        self.columns = columns
        self.queries = []

    def rows(self, sql):
        self.queries.append(sql)
        if not sql.startswith('SELECT '):
            raise AssertionError('Non-read query')
        return [{'name': name} for name in self.columns] if sql == LOG_COLUMNS else []


class ActivityTests(unittest.TestCase):
    def test_drop_detail_query_is_bounded_and_read_only(self):
        db = FakeDB(set())
        self.assertEqual(read(db, DROP_DETAILS), {'rows': []})
        self.assertIn('LIMIT 5', db.queries[0])
        self.assertIn("query_kind='Drop'", db.queries[0])

    def test_log_query_only_when_columns_exist(self):
        names = {'event_date','event_time','type','query_id','initial_user',
                 'query_kind','tables','written_rows'}
        db = FakeDB(names)
        self.assertEqual(inspect(db)['recent_writes'], {'rows': []})
        self.assertIn(RECENT_WRITES, db.queries)
        self.assertIn(RECENT_OPERATIONS, db.queries)
        missing = FakeDB(names - {'tables'})
        self.assertIn('unavailable', inspect(missing)['recent_writes']['error'])
        self.assertNotIn(RECENT_WRITES, missing.queries)
        self.assertNotIn(RECENT_OPERATIONS, missing.queries)

    def test_http_error_body_is_bounded_and_visible(self):
        class ErrorDB:
            def rows(self, sql):
                raise HTTPError('http://localhost', 500, 'error', {}, BytesIO(b'Bad query'))
        self.assertEqual(read(ErrorDB(), 'SELECT 1'), {'error': 'HTTP 500: Bad query'})


if __name__ == '__main__':
    unittest.main()
