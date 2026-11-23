"""Tests for longest-prefix fund classification."""
import unittest

from prepare_official_fund_gap import classify


class FundPrefixTests(unittest.TestCase):
    def test_longest_rule_wins(self):
        rules = [dict(market='SH', codepre='5', type=4),
                 dict(market='SH', codepre='520', type=5)]
        self.assertEqual(classify('520500', 'SH', rules), (5, None))

    def test_ambiguous_rule_is_held(self):
        rules = [dict(market='SZ', codepre='158', type=4),
                 dict(market='SZ', codepre='158', type=5)]
        self.assertEqual(classify('158000', 'SZ', rules), (None, 'AMBIGUOUS_PREFIX_RULE'))

    def test_non_fund_rule_is_held(self):
        self.assertEqual(classify('158000', 'SZ', [dict(market='SZ', codepre='158', type=1)]),
                         (None, 'NON_FUND_PREFIX_TYPE_1'))


if __name__ == '__main__':
    unittest.main()
