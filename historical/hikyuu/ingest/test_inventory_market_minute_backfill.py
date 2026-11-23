import unittest

from historical.hikyuu.ingest.inventory_market_minute_backfill import build_inventory


def record(market, code, kind, valid=1):
    return dict(market=market, code=code, name=code, type=kind, valid=valid,
                startDate=20250101, endDate=99999999)


class MarketInventoryTests(unittest.TestCase):
    def test_includes_stocks_indices_etfs_and_inactive_without_date_filter(self):
        catalog = [record('SH', '600001', 1, 0), record('SH', '900001', 3),
                   record('SZ', '000001', 8), record('BJ', '920001', 11),
                   record('SH', '000001', 2), record('SH', '510300', 5),
                   record('SH', '501000', 4)]
        coverage = [dict(market='SH', code='510300', months=[
            [202201, '12', '2022-01-04 09:30:00', '2022-01-04 09:41:00']])]
        result = build_inventory(catalog, coverage)
        by_code = {r['symbol']: r for r in result['candidates']}
        self.assertEqual(len(by_code), 6)
        self.assertEqual(by_code['510300.SH']['category'], 'etf')
        self.assertEqual(by_code['000001.SH']['category'], 'index')
        self.assertEqual(by_code['900001.SH']['category'], 'stock')
        self.assertEqual(by_code['600001.SH']['valid'], 0)
        self.assertEqual(by_code['510300.SH']['months'][0]['bars'], 12)
        self.assertNotIn('501000.SH', by_code)

    def test_duplicate_catalog_codes_are_held(self):
        row = record('SH', '600001', 1)
        result = build_inventory([row, row], [])
        self.assertFalse(result['candidates'])
        self.assertEqual(len(result['blocked']), 2)
        self.assertEqual(result['blocked'][0]['reason'], 'DUPLICATE_IDENTITY')

    def test_duplicate_or_out_of_scope_months_fail(self):
        catalog = [record('SH', '600001', 1)]
        for months in ([[202104, 1, 'x', 'y']],
                       [[202201, 1, 'x', 'y'], [202201, 1, 'x', 'y']]):
            with self.assertRaises(ValueError):
                build_inventory(catalog, [dict(market='SH', code='600001', months=months)])


if __name__ == '__main__':
    unittest.main()
