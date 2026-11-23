"""Full-row archive quality checks catch bounds and cross-chunk key errors."""
import unittest
from unittest.mock import patch

import numpy as np

from audit_index_archive_quality import scan_node


DTYPE = [(name, '<i8') for name in
         ('datetime', 'openPrice', 'highPrice', 'lowPrice',
          'closePrice', 'transAmount', 'transCount')]


def rows(*stamps):
    return np.array([(stamp, 3000, 3010, 2990, 3005, 100, 200)
                     for stamp in stamps], dtype=DTYPE)


class QualityTests(unittest.TestCase):
    def test_clean_archive_window_and_chunk_boundary(self):
        data = rows(202403060000, 202403070000, 202403080000, 202610100000)
        with patch('audit_index_archive_quality.CHUNK', 2):
            result = scan_node(data, 'DAY', np)
        self.assertEqual(result['rows'], 2)
        self.assertEqual((result['first'], result['last']),
                         (202403070000, 202403080000))
        self.assertFalse(any(result['problems'].values()))

    def test_duplicate_and_bad_fields_are_reported(self):
        data = rows(202403070931, 202403070932, 202403070932)
        data[1]['highPrice'] = 2999
        data[2]['transAmount'] = 2**64 // 1000 + 1
        with patch('audit_index_archive_quality.CHUNK', 2):
            result = scan_node(data, '1MIN', np)
        self.assertEqual(result['problems']['duplicate_or_unordered'], 1)
        self.assertEqual(result['problems']['bad_ohlc'], 1)
        self.assertEqual(result['problems']['ohlc_high_below_open'], 1)
        self.assertEqual(result['problems']['overflow_after_official_scale'], 1)
        bad = next(row for row in result['examples'] if row['issue'] == 'bad_ohlc')
        self.assertEqual(bad['rules'], ['high_below_open', 'high_below_close'])
        self.assertEqual(bad['openPrice'], 3000)

    def test_clock_and_dtype_guards(self):
        result = scan_node(rows(202403070936), '5MIN', np)
        self.assertEqual(result['problems']['bad_clock'], 1)
        with self.assertRaisesRegex(ValueError, 'Missing required'):
            scan_node(np.array([(202403070000,)], dtype=[('datetime', '<i8')]),
                      'DAY', np)


if __name__ == '__main__':
    unittest.main()
