"""Index archive close-outside-range diagnosis tests."""
import unittest

import numpy as np

from diagnose_index_archive_ohlc import chunk_exceptions, console_summary


DTYPE = [(name, '<i8') for name in
         ('datetime', 'openPrice', 'highPrice', 'lowPrice', 'closePrice')]


class ArchiveOHLCExceptionTests(unittest.TestCase):
    def test_reports_only_close_outside_range_and_exact_delta(self):
        data = np.array([
            (202403071459, 1000, 1020, 990, 1010),
            (202403071500, 1000, 1020, 990, 980),
            (202403081500, 1000, 1020, 990, 1035),
        ], dtype=DTYPE)
        result = chunk_exceptions(data, np)
        self.assertEqual([(row['direction'], row['delta']) for row in result],
                         [('close_below_low', 10), ('close_above_high', 15)])

    def test_rejects_other_ohlc_failures(self):
        data = np.array([(202403071500, 1000, 1020, 1001, 1010)], dtype=DTYPE)
        with self.assertRaisesRegex(ValueError, 'beyond close-outside-range'):
            chunk_exceptions(data, np)

    def test_console_summary_caps_histograms(self):
        clocks = {f'{value:04d}': value for value in range(20)}
        detail = dict(source_nodes=1, source_rows=20, exception_rows=20,
                      affected_identities=1, first=1, last=2,
                      by_market={'SH': 20}, by_direction={'close_above_high': 20},
                      by_clock=clocks, by_delta=clocks)
        report = dict(status='OK', production_writes=False, index_identities=1,
                      exception_rows=20, exceptions_sha256='hash',
                      report_directory='/tmp/report', by_period={'1MIN': detail})
        summary = console_summary(report)
        self.assertEqual(len(summary['by_period']['1MIN']['by_clock_top']), 10)
        self.assertEqual(summary['by_period']['1MIN']['by_clock_distinct'], 20)


if __name__ == '__main__':
    unittest.main()
