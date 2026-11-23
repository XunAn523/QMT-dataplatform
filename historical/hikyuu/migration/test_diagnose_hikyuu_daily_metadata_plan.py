"""Tests for concise daily metadata diagnosis."""
import unittest

from diagnose_hikyuu_daily_metadata_plan import (
    EXAMPLE_LIMIT, summarize_directory, summarize_history)
from prepare_hikyuu_daily_incremental import compact_names


class DailyMetadataDiagnosisTests(unittest.TestCase):
    def test_prepare_compacts_long_name_lists(self):
        self.assertEqual(compact_names(['c', 'a', 'b', 'd']),
                         {'count': 4, 'examples': ['a', 'b', 'c']})

    def test_directory_summary_keeps_counts_and_three_examples(self):
        rows = [dict(code=str(index)) for index in range(5)]
        report = {'sources': {
            'stock_BJ': {
                'missing_rows': 5, 'missing_examples': rows,
                'conflicting_rows': 0, 'wrong_type_rows': 0},
            'index': {
                'missing_rows': 0, 'conflicting_rows': 2,
                'conflict_examples': rows[:2], 'wrong_type_rows': 0}}}
        value = summarize_directory(report)
        self.assertEqual(value['totals'], {
            'conflicting': 2, 'missing': 5, 'wrong_type': 0})
        self.assertEqual(value['affected_sources']['stock_BJ'], {'missing': 5})
        self.assertEqual(len(value['missing_examples']), EXAMPLE_LIMIT)
        self.assertTrue(all(row['source'] == 'stock_BJ'
                            for row in value['missing_examples']))
        self.assertNotIn('fund_SH', value['affected_sources'])

    def test_history_summary_identifies_fields_without_long_lists(self):
        pinned = [
            dict(filename='gpcw20260331.zip', file_date=20260331,
                 bytes=10, md5='a' * 32),
            dict(filename='gpcw20260630.zip', file_date=20260630,
                 bytes=20, md5='b' * 32),
        ]
        current = [
            dict(filename='gpcw20260331.zip', file_date=20260331,
                 bytes=11, md5='c' * 32),
            dict(filename='gpcw20260630.zip', file_date=20260630,
                 bytes=20, md5='b' * 32),
            dict(filename='gpcw20260930.zip', file_date=20260930,
                 bytes=30, md5='d' * 32),
            dict(filename='gpcw20261231.zip', file_date=20261231,
                 bytes=40, md5='e' * 32),
        ]
        value = summarize_history(current, pinned, 20261017)
        self.assertEqual(value['eligible_archives'], 3)
        self.assertEqual(value['new_eligible_examples'], ['gpcw20260930.zip'])
        self.assertEqual(value['changed_eligible_count'], 1)
        self.assertEqual(value['changed_field_counts'], {'bytes': 1, 'md5': 1})
        self.assertEqual(value['future_examples'], ['gpcw20261231.zip'])


if __name__ == '__main__':
    unittest.main()
