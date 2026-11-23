"""Safety gates for the first QMT minute trading day."""
import unittest

from import_first_minute_day import (PERIODS, conversion_spot_check, converted, read_quality_rows,
                                     source, source_checks, target_relation, validated_day)


class FakeDB:
    def __init__(self, checks, missing=0):
        self.checks = checks
        self.missing = missing
        self.calls = []

    def rows(self, sql):
        self.calls.append(sql)
        return [{'n': self.missing}] if 'LEFT JOIN hku_base.stock' in sql else [self.checks]


class MinuteSafetyTests(unittest.TestCase):
    def test_date_bounds_and_fixed_tables(self):
        self.assertEqual(validated_day('2024-03-07'), '2024-03-07')
        self.assertEqual(validated_day('2026-10-09'), '2026-10-09')
        for day in ('2024-03-06', '2026-10-10', "2024-03-07'; DROP TABLE x"):
            with self.assertRaises(ValueError): validated_day(day)
        self.assertEqual(set(PERIODS), {'1m', '5m'})

    def test_published_unadjusted_source_and_preserved_clock(self):
        relation = source(PERIODS['1m'][0], '2024-03-07')
        sql = converted(relation)
        self.assertIn("adjustment='none'", sql)
        self.assertIn("='PUBLISHED'", sql)
        self.assertIn('bar_time AS date', sql)
        self.assertIn('volume*1000', sql)
        self.assertIn('floor(open*1000+0.5)', sql)
        self.assertIn("2024-03-07 00:00:00", target_relation('min_k', '2024-03-07'))

    def test_any_source_anomaly_or_missing_stock_stops(self):
        valid = dict(rows=100, unique_keys=100, bad_quality=0, bad_symbol=0,
                     bad_clock=0, bad_numeric=0, overflow=0)
        source_checks(FakeDB(valid), 'qmt_history_dev.qmt_kline_1m_raw WHERE 1', '2024-03-07')
        for key in ('bad_quality', 'bad_symbol', 'bad_clock', 'bad_numeric', 'overflow'):
            with self.subTest(key=key), self.assertRaises(ValueError):
                source_checks(FakeDB({**valid, key: 1}), 'source WHERE 1', '2024-03-07')
        source_checks(FakeDB({**valid, 'bad_quality': 1}),
                      'source WHERE 1', '2024-03-07', reviewed_quality_rows=1)
        with self.assertRaises(ValueError):
            source_checks(FakeDB({**valid, 'bad_quality': 2}),
                          'source WHERE 1', '2024-03-07', reviewed_quality_rows=1)
        with self.assertRaises(ValueError):
            source_checks(FakeDB({**valid, 'unique_keys': 99}), 'source WHERE 1', '2024-03-07')
        with self.assertRaises(ValueError):
            source_checks(FakeDB(valid, missing=1), 'source WHERE 1', '2024-03-07')

    def test_decimal_conversion_is_independently_compared(self):
        raw=dict(market='SH',code='600000',date=1709775000,open='9.9995',
                 high='10.5',low='9.98',close='10.01',amount='1234.99',volume='12')
        encoded=dict(market='SH',code='600000',date=1709775000,open=10000,
                     high=10500,low=9980,close=10010,amount=1234,volume=12000)
        class DB:
            def __init__(self, altered): self.altered=altered; self.calls=0
            def rows(self, sql):
                self.calls+=1
                return [raw] if self.calls==1 else [self.altered]
        self.assertEqual(conversion_spot_check(DB(encoded), 'source WHERE 1'),1)
        with self.assertRaises(ValueError):
            conversion_spot_check(DB({**encoded,'open':9999}), 'source WHERE 1')

    def test_quality_read_does_not_shadow_date_columns_in_source_filter(self):
        class DB:
            def rows(self, sql):
                self.sql = sql
                return [dict(symbol='600000.SH', trade_date_text='2024-07-26',
                             bar_time_text='2024-07-26 09:35:00', run_id='run',
                             quality_status='source_cross_period_mismatch',
                             source_row_hash='a' * 64)]

        db = DB()
        rows = read_quality_rows(db, source(PERIODS['5m'][0], '2024-07-26'))
        self.assertEqual(rows[0]['trade_date'], '2024-07-26')
        self.assertEqual(rows[0]['bar_time'], '2024-07-26 09:35:00')
        self.assertNotIn('trade_date_text', rows[0])
        self.assertIn("trade_date=toDate('2024-07-26')", db.sql)
        self.assertNotIn('AS trade_date,', db.sql)
        self.assertNotIn('AS bar_time,', db.sql)


if __name__ == '__main__': unittest.main()
