"""Native finance smoke check must reject missing client data."""
import unittest

from probe_native_finance_read import compare


class NativeFinanceReadTest(unittest.TestCase):
    def test_accepts_populated_client_samples(self):
        sql = [dict(market='SH', code='600000', stock_start_date=19991110, finance_rows=1,
                    finance_dates=[20261015], history_rows=10, weight_rows=3,
                    weight_dates=[20200101, 20210101, 20220101])]
        native = [dict(market='SH', code='600000', finance={'updated_date': '20261015'},
                       history_rows=10, weight_rows=3,
                       weight_dates=[20200101, 20210101, 20220101])]
        compare(sql, native)

    def test_rejects_empty_history(self):
        sql = [dict(market='SH', code='600000', stock_start_date=19991110, finance_rows=1,
                    finance_dates=[20261015], history_rows=10, weight_rows=3,
                    weight_dates=[20200101, 20210101, 20220101])]
        native = [dict(market='SH', code='600000', finance={'updated_date': '20261015'},
                       history_rows=0, weight_rows=3,
                       weight_dates=[20200101, 20210101, 20220101])]
        with self.assertRaisesRegex(ValueError, 'empty data'):
            compare(sql, native)

    def test_rejects_missing_native_weight_date(self):
        sql = [dict(market='SZ', code='000001', stock_start_date=19910403, finance_rows=1,
                    finance_dates=[20260815], history_rows=10, weight_rows=2,
                    weight_dates=[20200101, 20261022])]
        native = [dict(market='SZ', code='000001', finance={'updated_date': '20260815'},
                       history_rows=10, weight_rows=1, weight_dates=[20200101])]
        with self.assertRaisesRegex(ValueError, '20261022'):
            compare(sql, native)

    def test_rejects_missing_weight_even_before_stock_start(self):
        sql = [dict(market='SZ', code='000001', stock_start_date=19910403,
                    finance_rows=1, finance_dates=[20260815], history_rows=10,
                    weight_rows=2, weight_dates=[19900301, 19910403])]
        native = [dict(market='SZ', code='000001', finance={'updated_date': '20260815'},
                       history_rows=10, weight_rows=1, weight_dates=[19910403])]
        with self.assertRaisesRegex(ValueError, '19900301'):
            compare(sql, native)

    def test_accepts_native_weight_before_stock_start(self):
        sql = [dict(market='BJ', code='920030', stock_start_date=20201127,
                    finance_rows=1, finance_dates=[20260825], history_rows=10,
                    weight_rows=2, weight_dates=[20160801, 20201127])]
        native = [dict(market='BJ', code='920030', finance={'updated_date': '20260825'},
                       history_rows=10, weight_rows=2, weight_dates=[20160801, 20201127])]
        compare(sql, native)


if __name__ == '__main__':
    unittest.main()
