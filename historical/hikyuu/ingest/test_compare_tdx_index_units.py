import unittest

from historical.hikyuu.ingest.compare_tdx_index_units import capture, ratio


class IndexUnitTests(unittest.TestCase):
    def test_ratios_preserve_hypothesis_and_invalid_denominators(self):
        self.assertEqual(ratio('10000', '100'), 100.0)
        self.assertEqual(ratio('100', '100'), 1.0)
        self.assertIsNone(ratio(1, 0))
        self.assertIsNone(ratio(1, None))

    def test_captures_only_requested_dates_from_tdx(self):
        class API:
            def get_index_bars(self, *args):
                return [dict(year=2024, month=3, day=6, vol=100),
                        dict(year=2024, month=3, day=7, vol=200)]
        found, pages = capture(API(), 'SH', '000001', ['20240306', '20240307'])
        self.assertEqual(found['20240307']['vol'], 200)
        self.assertEqual(len(pages), 1)

    def test_rejects_duplicated_dates(self):
        class API:
            def get_index_bars(self, *args):
                return [dict(year=2024, month=3, day=7), dict(year=2024, month=3, day=7)]
        with self.assertRaises(ValueError):
            capture(API(), 'SH', '000001', ['20240307'])


if __name__ == '__main__':
    unittest.main()
