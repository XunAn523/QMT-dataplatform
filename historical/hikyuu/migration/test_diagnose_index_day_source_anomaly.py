"""Pinned daily index anomaly classification tests."""
import unittest

from diagnose_index_day_source_anomaly import quality


class AnomalyTests(unittest.TestCase):
    def test_valid_ohlc(self):
        self.assertEqual(quality(dict(openPrice=100, highPrice=110, lowPrice=90,
                                      closePrice=105)),
                         dict(valid=True, rules=[]))

    def test_all_ohlc_relations_are_reported(self):
        result = quality(dict(openPrice=100, highPrice=80, lowPrice=120,
                              closePrice=110))
        self.assertFalse(result['valid'])
        self.assertEqual(result['rules'], ['low_above_open', 'low_above_close',
                                           'high_below_open', 'high_below_close'])


if __name__ == '__main__':
    unittest.main()
