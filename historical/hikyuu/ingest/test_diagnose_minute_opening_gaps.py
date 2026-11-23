import unittest
from historical.hikyuu.ingest.diagnose_minute_opening_gaps import diagnose_opening_gaps


class OpeningGapDiagnosticTests(unittest.TestCase):
    def test_0954_start_is_recorded_without_filling(self):
        rows = [dict(source_index='20250512095400'), dict(source_index='20250512095500')]
        result = diagnose_opening_gaps(rows)
        self.assertEqual(result['affected_days'], 1)
        self.assertEqual(result['cases'][0]['candidate_missing_from'], '09:30')
        self.assertEqual(result['cases'][0]['candidate_missing_through'], '09:53')
        self.assertEqual(result['cases'][0]['candidate_missing_minutes'], 24)
        self.assertEqual(len(rows), 2)

    def test_0930_open_and_no_morning_are_distinguished(self):
        rows = [dict(source_index='20250512093000'), dict(source_index='20250513130000')]
        result = diagnose_opening_gaps(rows)
        self.assertEqual(result['days_with_rows'], 2)
        self.assertEqual(result['cases'], [dict(day='20250513', status='NO_MORNING_BARS_OBSERVED')])


if __name__ == '__main__':
    unittest.main()
