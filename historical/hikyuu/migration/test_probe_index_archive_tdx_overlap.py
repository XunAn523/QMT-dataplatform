"""Official index bar labels and encoded values remain stable at the overlap."""
import unittest

from probe_index_archive_tdx_overlap import encoded, stamp


class OverlapTests(unittest.TestCase):
    def test_official_bar_encoding_and_labels(self):
        bar = dict(year=2026, month=9, day=15, hour=9, minute=35,
                   open=3000.125, high=3001.25, low=2999.5, close=3000.5,
                   amount=1234.9, vol=567.125)
        self.assertEqual(stamp(bar, 'DAY'), 202609150000)
        self.assertEqual(stamp(bar, '5MIN'), 202609150935)
        self.assertEqual(encoded(bar), dict(openPrice=3000125, highPrice=3001250,
                                            lowPrice=2999500, closePrice=3000500,
                                            transAmount=1234, transCount=567125))


if __name__ == '__main__':
    unittest.main()
