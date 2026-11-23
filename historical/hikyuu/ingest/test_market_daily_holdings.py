import unittest

from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS, PREVIOUS_HOLDINGS, split_universe
from historical.hikyuu.ingest.recent_holdings_contract import SYMBOLS as REVIEWED_HOLDINGS


class DailyHoldingsTests(unittest.TestCase):
    def test_config_adds_five_symbols_to_the_previously_reviewed_holdings(self):
        self.assertEqual(set(PREVIOUS_HOLDINGS), REVIEWED_HOLDINGS)
        self.assertEqual(len(HOLDINGS), 31)
        self.assertEqual(set(HOLDINGS) - REVIEWED_HOLDINGS,
                         {'920018.BJ', '920022.BJ', '920037.BJ', '920098.BJ', '920101.BJ'})
        self.assertTrue(REVIEWED_HOLDINGS <= set(HOLDINGS))

    def test_fixed_holdings_run_first_and_missing_are_explicit(self):
        universe = ['000001.SH', '920018.BJ', HOLDINGS[0]]
        result = split_universe(universe)
        self.assertEqual(result['holdings'], [HOLDINGS[0], '920018.BJ'])
        self.assertEqual(result['remaining'], ['000001.SH'])
        self.assertEqual(len(result['holdings_missing']), 29)
        self.assertFalse(set(result['holdings']) & set(result['remaining']))

    def test_malformed_or_duplicate_input_is_rejected(self):
        for universe in (['not-a-symbol'], ['000001.SH', '000001.SH']):
            with self.assertRaises(ValueError):
                split_universe(universe)


if __name__ == '__main__':
    unittest.main()
