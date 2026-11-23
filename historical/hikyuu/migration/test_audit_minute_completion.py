"""Receipt integrity checks used by the final minute audit."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from audit_minute_completion import published_days_query, receipt_totals


class MinuteCompletionReceiptTests(unittest.TestCase):
    def test_published_days_query_is_bounded_to_import_window(self):
        query = published_days_query()
        self.assertIn("trade_date BETWEEN toDate('2024-03-07')", query)
        self.assertIn("AND toDate('2026-10-09')", query)
        self.assertIn("adjustment='none'", query)

    def test_accepts_only_verified_day_with_matching_market_counts(self):
        with tempfile.TemporaryDirectory() as directory:
            receipt = Path(directory) / 'minute_production/1m/2024-03-07/completed.json'
            receipt.parent.mkdir(parents=True)
            item = dict(date='2024-03-07', period='1m', target='min_k',
                        status='IMPORTED_AND_VERIFIED', source_rows=2,
                        client_sample_rows=1,
                        expected_by_market=[dict(market='SH', rows=2, unique_keys=2)])
            receipt.write_text(json.dumps(item), encoding='utf-8')
            with patch('audit_minute_completion.BASE', Path(directory)):
                self.assertEqual(receipt_totals('1m'), ({'2024-03-07'}, 2))
                item['expected_by_market'][0]['unique_keys'] = 1
                receipt.write_text(json.dumps(item), encoding='utf-8')
                with self.assertRaisesRegex(ValueError, 'Invalid or duplicate'):
                    receipt_totals('1m')


if __name__ == '__main__':
    unittest.main()
