"""Tests for the read-only day_k drift diagnosis."""
from io import BytesIO
import unittest
from urllib.error import HTTPError

from diagnose_day_k_drift import (
    INDEX_SCOPE, MARKET_TOTALS, MUTATIONS, PARTS, RECENT_EVENTS,
    RECENT_OPERATIONS, TOP_INDICES, diagnose, safe_rows, summary,
)


class FakeDB:
    def __init__(self):
        self.queries = []

    def rows(self, sql):
        self.queries.append(sql)
        if sql == INDEX_SCOPE:
            return [{'market': 'SH', 'security_class': 'INDEX', 'rows': 10}]
        if sql == MARKET_TOTALS:
            return [{'market': 'SH', 'rows': 20}]
        if sql == RECENT_EVENTS:
            return [{'query_id': str(i)} for i in range(5)]
        if sql == PARTS:
            return [{'name': str(i)} for i in range(5)]
        if sql == TOP_INDICES:
            return [{'code': str(i)} for i in range(5)]
        return []


class DiagnosisTests(unittest.TestCase):
    def test_every_database_statement_is_select(self):
        db = FakeDB()
        report = diagnose(db)
        self.assertEqual(report['status'], 'DAY_K_DRIFT_DIAGNOSED_NO_WRITES')
        self.assertEqual(set(db.queries), {
            MARKET_TOTALS, INDEX_SCOPE, TOP_INDICES, PARTS, MUTATIONS,
            RECENT_OPERATIONS, RECENT_EVENTS,
        })
        self.assertTrue(all(query.startswith('SELECT ') for query in db.queries))

    def test_console_summary_limits_examples(self):
        result = summary(diagnose(FakeDB()))
        self.assertEqual(len(result['recent_event_examples']['rows']), 3)
        self.assertEqual(len(result['recent_part_examples']['rows']), 3)
        self.assertEqual(len(result['top_index_examples']), 3)

    def test_classification_failure_is_explicit(self):
        class BrokenDB(FakeDB):
            def rows(self, sql):
                if sql == INDEX_SCOPE:
                    raise RuntimeError('scan failed')
                return super().rows(sql)

        report = diagnose(BrokenDB())
        self.assertEqual(report['status'],
                         'DAY_K_DRIFT_DIAGNOSIS_INCOMPLETE_NO_WRITES')
        self.assertIn('scan failed', report['classification']['index_scope']['error'])

    def test_http_error_body_is_visible_and_bounded(self):
        class ErrorDB:
            def rows(self, sql):
                raise HTTPError('http://localhost', 500, 'error', {},
                                BytesIO(b'query failed' * 200))

        result = safe_rows(ErrorDB(), MARKET_TOTALS)
        self.assertTrue(result['error'].startswith('HTTP 500: query failed'))
        self.assertLessEqual(len(result['error']), 1000)


if __name__ == '__main__':
    unittest.main()
