import unittest

from historical.hikyuu.ingest.verify_cold_day_client import check_samples


class ColdDaySampleTests(unittest.TestCase):
    def test_detects_changed_or_missing_records(self):
        original = [{'market': 'SH', 'code': '600519', 'close': 1000}]
        check_samples(original, [dict(original[0])])
        for altered in ([], [dict(original[0], close=1001)]):
            with self.assertRaises(ValueError):
                check_samples(original, altered)


if __name__ == '__main__':
    unittest.main()
