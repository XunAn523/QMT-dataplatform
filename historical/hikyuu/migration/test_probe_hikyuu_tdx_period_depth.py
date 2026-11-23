"""Tests for the read-only Hikyuu/TDX period-depth probe."""
import unittest

from probe_hikyuu_tdx_period_depth import (
    NO_DIRECT_SOURCE, PERIODS, console_period, probe_depth, summarize,
    table_inventory,
)


class DB:
    def rows(self, _sql):
        names = [value[0] for value in PERIODS.values()]
        names.extend(item['table'] for item in NO_DIRECT_SOURCE.values())
        return [{'name': name, 'rows': 0} for name in names]


class API:
    def get_index_bars(self, _category, _market, _code, offset, count):
        total = 1733
        if offset >= total:
            return []
        n = min(count, total - offset)
        return [{'year': 2026, 'month': 10, 'day': 16, 'hour': 15, 'minute': 0}
                for _ in range(n)]


class ProbeTests(unittest.TestCase):
    def test_inventory_requires_all_formal_kline_tables(self):
        self.assertEqual(len(table_inventory(DB())), 12)

    def test_exact_boundary_uses_single_row_binary_search(self):
        result = probe_depth(API(), 'get_index_bars', 'SH', '000001', 8, True, 240)
        self.assertEqual(result['status'], 'EXACT_BOUNDARY')
        self.assertEqual(result['depth_rows'], 1733)
        self.assertEqual(result['first'], '2026-10-16 15:00')
        self.assertEqual(result['approx_full_sessions'], 7.22)

    def test_summary_keeps_handlers_and_market_dates(self):
        details = [
            {'period': name, 'status': 'EXACT_BOUNDARY', 'kind': 'INDEX',
             'market': 'SH', 'first': '2026-01-01', 'depth_rows': 10}
            for name in PERIODS
        ]
        result = summarize(details)
        self.assertEqual(result['DAY']['configured_handler'], 'HIKYUU_OFFICIAL_TDX')
        self.assertEqual(result['WEEK']['configured_handler'], 'HIKYUU_OFFICIAL_TDX')
        self.assertEqual(result['DAY']['index']['first_earliest'], '2026-01-01')
        self.assertEqual(result['DAY']['index']['depth_rows_min'], 10)
        self.assertEqual(result['DAY']['equity']['samples'], 0)
        compact = console_period('DAY', result['DAY'])
        self.assertEqual(compact['index']['first_range'],
                         ['2026-01-01', '2026-01-01'])
        self.assertNotIn('first_range', compact['equity'])


if __name__ == '__main__':
    unittest.main()
