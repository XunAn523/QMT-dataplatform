import unittest
from historical.hikyuu.ingest.inspect_terminal_cache_coverage import compare_coverage, compare_coverage_many


def row(stamp, close='12.1'):
    return dict(source_index=stamp, time='100', open='12.0', high='12.5', low='11.9',
                close=close, volume='100', amount='120000')


class CoverageTests(unittest.TestCase):
    def test_all_cached_data_must_be_acknowledged_and_equal(self):
        a, b = row('20240306093000'), row('20240306093100')
        self.assertTrue(compare_coverage([a, b], [a])['all_cache_rows_covered'])
        self.assertFalse(compare_coverage([a], [a, b])['all_cache_rows_covered'])
        self.assertFalse(compare_coverage([a], [dict(a, close='12.2')])['all_cache_rows_covered'])
        self.assertFalse(compare_coverage([a], [])['all_cache_rows_covered'])

    def test_decimal_string_format_differences_do_not_change_values(self):
        a = row('20240306093000')
        self.assertTrue(compare_coverage([a], [dict(a, close='12.1000')])['all_cache_rows_covered'])

    def test_duplicate_timestamps_stop(self):
        a = row('20240306093000')
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            compare_coverage([a, a], [a])

    def test_unacknowledged_rows_are_counted_by_date(self):
        a = row('20240306093000')
        b = row('20240307093000')
        c = row('20240307093100')
        result = compare_coverage([a], [a, b, c])
        self.assertEqual(result['outside_days'], {'20240307': 2})

    def test_multiple_acked_chunks_union_and_conflicts(self):
        a = row('20240306093000')
        b = row('20240307093000')
        self.assertTrue(compare_coverage_many([[a], [b], [a]], [a, b])['all_cache_rows_covered'])
        with self.assertRaisesRegex(ValueError, 'Conflicting'):
            compare_coverage_many([[a], [dict(a, close='12.2')]], [a])


if __name__ == '__main__':
    unittest.main()
