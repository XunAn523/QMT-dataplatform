import unittest
from types import SimpleNamespace
from historical.hikyuu.ingest.probe_weight_sensitivity import summarize, run


class SensitivityTests(unittest.TestCase):
    def rows(self):
        return [dict(mode=mode, datetime=day, open=10., high=10., low=10., close=10.)
                for mode in ('none', 'back', 'back_ratio')
                for day in ('2020-07-22 00:00:00', '2020-07-24 00:00:00')]

    def test_unchanged_and_suogu_effect(self):
        rows = self.rows()
        self.assertEqual(summarize(rows)['back']['max_price_change'], 0)
        for row in rows:
            if row['mode'] != 'none' and row['datetime'].startswith('2020-07-24'):
                for key in ('open', 'high', 'low', 'close'):
                    row[key] *= .58
        result = summarize(rows)
        self.assertAlmostEqual(result['back']['post_event_ratio'], .58)
        self.assertEqual(result['back']['pre_event_ratio'], 1)

    def test_duplicate_rejected(self):
        rows = self.rows()
        with self.assertRaisesRegex(ValueError, 'Duplicate'):
            summarize(rows + [rows[0]])

    def test_production_connection_rejected(self):
        for readonly, port, user in ((True, 12345, 'probe'), (False, 8123, 'probe'),
                                     (False, 12345, 'default')):
            db = SimpleNamespace(url='http://127.0.0.1:' + str(port), readonly=readonly, user=user)
            with self.assertRaisesRegex(ValueError, 'isolated'):
                run(db, None, None, None, None, None, None)


if __name__ == '__main__':
    unittest.main()
