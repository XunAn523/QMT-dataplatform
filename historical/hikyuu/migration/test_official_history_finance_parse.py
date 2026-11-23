"""Offline checks for the official archive parse summary."""
import unittest

from probe_official_history_finance_parse import summarize


class ParseSummaryTests(unittest.TestCase):
    def test_counts_valid_rows_and_flags_duplicate_or_bad_identity(self):
        rows = [
            (20240331, 'SH600000', 20240329, b'\x01\x02'),
            (20240331, 'SZ000001', 20240328, b'\x03'),
            (20240331, 'SH600000', 20240329, b'\x04'),
            (20240331, None, 20240328, b'\x05'),
        ]
        result = summarize(rows, 20240331)
        self.assertEqual(result['rows'], 4)
        self.assertEqual(result['valid_rows'], 2)
        self.assertEqual(result['by_market'], {'SH': 1, 'SZ': 1})
        self.assertEqual(result['first_report_date'], 20240328)
        self.assertEqual(result['last_report_date'], 20240329)
        self.assertEqual(result['invalid_count'], 2)
        self.assertEqual([item['reason'] for item in result['invalid_examples']],
                         ['duplicate_key', 'identity_or_value_type'])
        self.assertEqual(result['identical_duplicates'], 0)
        self.assertEqual(result['conflicting_duplicates'], 1)
        self.assertEqual(result['invalid_examples'][0]['market_code'], 'SH600000')
        self.assertFalse(result['invalid_examples'][0]['identical_payload'])


if __name__ == '__main__':
    unittest.main()
