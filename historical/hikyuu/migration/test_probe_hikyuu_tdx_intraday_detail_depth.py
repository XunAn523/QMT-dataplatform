"""Tests for the read-only TDX timeline/transdata depth probe."""
import unittest

from probe_hikyuu_tdx_intraday_detail_depth import (
    TRANS_OFFICIAL_PAGES, TRANS_PAGE_SIZE, boundary, console_line,
    summarize, table_inventory, timeline_day, trading_days, trans_day,
)


class DB:
    def rows(self, _sql):
        return [{'name': 'timeline', 'rows': 0},
                {'name': 'transdata', 'rows': 0}]


class API:
    def get_index_bars(self, _category, _market, _code, offset, count):
        rows = [
            {'year': 2026, 'month': 10, 'day': day, 'vol': vol}
            for day, vol in ((16, 1), (15, 1), (14, 0), (13, 1))
        ]
        return rows[offset:offset + count]

    def get_history_minute_time_data(self, _market, _code, day):
        return [{}] * (240 if day >= 20261015 else 0)

    def get_history_transaction_data(self, _market, _code, offset, count, day):
        if day < 20261015 or offset >= 4500:
            return []
        return [{}] * min(count, 4500 - offset)


class CappedAPI:
    def get_history_transaction_data(self, _market, _code, offset, count, _day):
        total = TRANS_OFFICIAL_PAGES * TRANS_PAGE_SIZE + 1
        if offset >= total:
            return []
        return [{}] * min(count, total - offset)


class ProbeTests(unittest.TestCase):
    def test_inventory_requires_both_formal_tables(self):
        self.assertEqual(table_inventory(DB()), {'timeline': 0, 'transdata': 0})

    def test_calendar_filters_zero_volume_and_sorts(self):
        days = trading_days(API(), 'get_index_bars', 'SH', '000001')
        self.assertEqual(days, [(20261013, '2026-10-13'),
                                (20261015, '2026-10-15'),
                                (20261016, '2026-10-16')])

    def test_timeline_matches_official_exact_240_rule(self):
        self.assertEqual(timeline_day(API(), 'SH', '000001', 20261015)['response'],
                         'EXACT_240')
        self.assertFalse(timeline_day(API(), 'SH', '000001', 20261013)['available'])

    def test_boundary_finds_and_validates_first_available_day(self):
        days = [(20261013, '2026-10-13'), (20261014, '2026-10-14'),
                (20261015, '2026-10-15'), (20261016, '2026-10-16')]
        result = boundary(days, lambda day: {'available': day >= 20261015})
        self.assertEqual(result['status'], 'EXACT_OBSERVED_BOUNDARY')
        self.assertEqual(result['first'], '2026-10-15')
        self.assertEqual(result['available_sessions'], 2)

    def test_transaction_full_day_detects_official_page_cap(self):
        result = trans_day(CappedAPI(), 'SH', '600000', 20261016, full=True)
        self.assertEqual(result['rows'], TRANS_OFFICIAL_PAGES * TRANS_PAGE_SIZE)
        self.assertTrue(result['official_page_cap_reached'])

    def test_compact_summary_includes_depth_and_cap(self):
        details = [{
            'kind': 'EQUITY',
            'TRANSACTION': {
                'status': 'EXACT_OBSERVED_BOUNDARY', 'first': '2026-10-15',
                'available_sessions': 2, 'span_calendar_days': 2,
                'boundary_response': {'official_page_cap_reached': True},
            },
        }]
        compact = console_line('TRANSACTION', summarize(details, 'TRANSACTION'))
        self.assertEqual(compact['equity']['first_range'],
                         ['2026-10-15', '2026-10-15'])
        self.assertEqual(compact['equity']['official_page_cap_reached_samples'], 1)


if __name__ == '__main__':
    unittest.main()
