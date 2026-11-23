import datetime as dt
import unittest

from historical.hikyuu.ingest.inventory_market_minute_scope import classify


class InventoryTests(unittest.TestCase):
    def test_sample_excludes_duplicates_invalid_and_future_dates(self):
        def stock(market, code, start, valid=1, kind=1):
            return dict(market=market, code=code, name=code, type=kind, valid=valid,
                        startDate=start, endDate=99999999)
        duplicate = stock('SH', '600001', 20100101)
        rows = [duplicate, duplicate.copy(), stock('SH', '600002', 20200201),
                stock('SZ', '000001', 19910101), stock('BJ', '920001', 20250101),
                stock('BJ', '920002', 20270201), stock('SZ', '000002', 20201301),
                stock('SH', '600003', 20100101, valid=0)]
        report = classify(rows, dt.date(2026, 11, 2))
        self.assertEqual([r['symbol'] for r in report['sample_candidates']],
                         ['600002.SH', '000001.SZ', '920001.BJ'])
        self.assertEqual(len(report['duplicate_keys']), 1)
        self.assertEqual(report['invalid_candidate_dates'], 1)
        self.assertEqual(sum(g['count'] for g in report['groups']), len(rows))


if __name__ == '__main__':
    unittest.main()
