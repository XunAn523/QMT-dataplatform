import unittest

from historical.hikyuu.ingest.compare_market_asset_overlap import metrics


def row(stamp, volume, amount=1000, price=5000):
    return dict(market='SH', code='000001', date=stamp, open=price, high=price,
                low=price, close=price, volume=volume, amount=amount)


class AssetOverlapTests(unittest.TestCase):
    def test_ratios_only_use_matching_nonzero_keys(self):
        result = metrics([row(1, 10000), row(2, 0), row(3, 500)],
                         [row(1, 100), row(2, 0), row(4, 10)])
        self.assertEqual(result['common_keys'], 2)
        self.assertEqual(result['source_only'], 1)
        self.assertEqual(result['target_only'], 1)
        self.assertEqual(result['volume_positive_pairs'], 1)
        self.assertEqual(result['volume_ratio_median'], 100.0)
        self.assertEqual(result['volume_ratio_near_100'], 1)
        self.assertEqual(result['amount_ratio_median'], 1.0)

    def test_no_overlap_does_not_infer_a_ratio(self):
        result = metrics([row(1, 10)], [])
        self.assertIsNone(result['volume_ratio_median'])
        self.assertEqual(result['target_rows'], 0)

    def test_duplicate_key_is_not_silently_overwritten(self):
        with self.assertRaises(ValueError):
            metrics([row(1, 10)], [row(1, 10), row(1, 10)])


if __name__ == '__main__':
    unittest.main()
