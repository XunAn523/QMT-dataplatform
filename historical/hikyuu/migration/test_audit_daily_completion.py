"""Daily completion receipt validation."""
import json
from pathlib import Path
import tempfile
import unittest

from audit_daily_completion import receipt_totals


class DailyCompletionTests(unittest.TestCase):
    def test_valid_and_partial_day_receipts(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            first = base / 'first_daily_production_20240307/run_c_m9c_vw/report.json'
            first.parent.mkdir(parents=True)
            first.write_text(json.dumps(dict(status='IMPORTED_AND_VERIFIED',
                                             candidate_rows=5251, client_rows=5251)))
            next_day = base / 'daily_production/2024-03-08/completed.json'
            next_day.parent.mkdir(parents=True)
            valid = dict(date='2024-03-08', status='IMPORTED_AND_VERIFIED',
                         source_rows=10, candidate_rows=10, client_rows=10, held_rows=0)
            next_day.write_text(json.dumps(valid))
            self.assertEqual(receipt_totals(base)['2024-03-08'], 10)
            valid['held_rows'] = 1
            next_day.write_text(json.dumps(valid))
            with self.assertRaisesRegex(ValueError, 'Invalid'):
                receipt_totals(base)


if __name__ == '__main__':
    unittest.main()
