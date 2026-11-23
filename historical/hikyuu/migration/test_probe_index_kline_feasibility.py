"""Index K-line probe guard and response-shape tests."""
import unittest

from probe_index_kline_feasibility import bars_summary, inventory, source_probe


class DB:
    def __init__(self):
        self.queries = []

    def rows(self, sql):
        self.queries.append(sql)
        if 'FROM hku_base.stock' in sql:
            return [{'market': m, 'code': c, 'name': c,
                     'startDate': 20240307, 'endDate': 99999999}
                    for m, c in (('BJ', '899050'), ('SH', '000001'), ('SZ', '399001'))]
        return [{'rows': 0, 'first': '1970-01-01 00:00:00',
                 'last': '1970-01-01 00:00:00'}]


class API:
    def __init__(self):
        self.calls = []

    def get_index_bars(self, category, market, code, offset, count):
        self.calls.append((category, market, code, offset, count))
        if offset == 160000:
            return None
        return [{'year': 2024, 'month': 3, 'day': 7, 'hour': 9, 'minute': 35}]


class ProbeTests(unittest.TestCase):
    def test_read_only_inventory_and_market_counts(self):
        db = DB()
        stocks, counts, target = inventory(db)
        self.assertEqual(len(stocks), 3)
        self.assertEqual(counts, {'BJ': 1, 'SH': 1, 'SZ': 1})
        self.assertEqual(len(target), 9)
        self.assertTrue(all(sql.startswith('SELECT ') for sql in db.queries))

    def test_bounded_probe_covers_three_markets_and_old_offsets(self):
        api = API()
        rows = source_probe(api)
        self.assertEqual(len(rows), 69)
        self.assertIn((8, 2, '899050', 160000, 800), api.calls)
        self.assertIn((0, 1, '000001', 12800, 800), api.calls)
        self.assertEqual(rows[0]['first'], '2024-03-07')
        self.assertEqual(rows[-2]['response'], 'BARS')
        self.assertEqual(rows[-1]['response'], 'NONE')

    def test_missing_result_is_not_mistaken_for_complete_coverage(self):
        self.assertEqual(bars_summary(None, '1MIN'), {'rows': 0, 'response': 'NONE'})


if __name__ == '__main__':
    unittest.main()
