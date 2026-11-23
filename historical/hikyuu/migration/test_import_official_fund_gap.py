"""Safety gates for the pinned official ETF directory append."""
import unittest

from import_official_fund_gap import EXPECTED_BANDS, build_plan


def sample():
    source = [dict(source='stock', market='SH', code=f'{i:06}', name='existing')
              for i in range(8211)]
    missing = []
    for (market, prefix), count in EXPECTED_BANDS.items():
        missing.extend(dict(source='fund', market=market,
                            code=f'{prefix}{i:03}', name=f'ETF {i}')
                       for i in range(count))
    source += missing
    stocks = [dict(market='SH', code=f'{100000+i:06}', type=1)
              for i in range(8566)]
    rules = [dict(id=i+1, market='SH', codepre=f'{200000+i:06}', type=1,
                  description='A share')
             for i in range(38)]
    return source, stocks, rules


class FundImportPlanTests(unittest.TestCase):
    def test_pinned_etf_bands(self):
        candidates, new_rules, counts = build_plan(*sample())
        self.assertEqual(len(candidates), 119)
        self.assertEqual(len(new_rules), 5)
        self.assertEqual([row['id'] for row in new_rules], [39, 40, 41, 42, 43])
        self.assertEqual(counts, EXPECTED_BANDS)
        self.assertEqual({row['type'] for row in candidates}, {5})

    def test_non_etf_is_rejected(self):
        source, stocks, rules = sample()
        source[-1]['name'] = 'Unclassified fund'
        with self.assertRaisesRegex(ValueError, 'non-ETF'):
            build_plan(source, stocks, rules)

    def test_stock_overlap_is_rejected(self):
        source, stocks, rules = sample()
        source[0]['code'] = '520123'
        with self.assertRaisesRegex(ValueError, 'overlaps'):
            build_plan(source, stocks, rules)


if __name__ == '__main__':
    unittest.main()
