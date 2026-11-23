"""Daily index source capture guards and official encoding tests."""
import hashlib
from datetime import date, timedelta
import unittest

from collect_index_day_source import (EXPECTED_IDENTITY_SHA256, FIELDS,
                                      convert_bars, source_identity)


class FakeDB:
    def __init__(self, keys):
        self.keys = keys
        self.queries = []

    def rows(self, sql):
        self.queries.append(sql)
        return [dict(market=market, code=code) for market, code in self.keys]


class FakeDatetime:
    def __init__(self, value):
        self.value = value

    def timestamp_utc(self):
        return self.value * 1000000


def bar(day, **changes):
    row = dict(year=day // 10000, month=day // 100 % 100, day=day % 100,
               open=3000.125, high=3001.25, low=2999.5, close=3000.5,
               amount=1234.9, vol=567.125)
    row.update(changes)
    return row


class DailyCaptureTests(unittest.TestCase):
    def test_identity_is_ordered_and_pinned(self):
        keys = ([('BJ', '899050')] + [('SH', f'{i:06d}') for i in range(209)]
                + [('SZ', f'{i:06d}') for i in range(365)])
        db = FakeDB(keys)
        expected_hash = hashlib.sha256(''.join(m + c + '\n' for m, c in keys).encode()).hexdigest()
        self.assertNotEqual(expected_hash, EXPECTED_IDENTITY_SHA256)
        with self.assertRaisesRegex(ValueError, 'Pinned index identity list changed'):
            source_identity(db)
        self.assertEqual(db.queries, [
            'SELECT market,code FROM hku_base.stock WHERE type=2 ORDER BY market,code'])

    def test_clips_window_and_uses_official_hikyuu_encoding(self):
        rows, status = convert_bars([bar(20240306), bar(20240307), bar(20261009),
                                     bar(20261015)], 'SH', '000001', FakeDatetime)
        self.assertEqual(status, 'BARS')
        self.assertEqual(len(rows), 2)
        self.assertEqual(tuple(rows[0]), FIELDS)
        self.assertEqual(rows[0], dict(market='SH', code='000001', date=202403070000,
                                       open=3000125, high=3001250, low=2999500,
                                       close=3000500, amount=1234, volume=567125))
        self.assertEqual(rows[-1]['date'], 202610090000)

    def test_missing_empty_and_invalid_bars_are_distinct(self):
        self.assertEqual(convert_bars(None, 'SZ', '399001', FakeDatetime),
                         ([], 'SOURCE_NONE'))
        self.assertEqual(convert_bars([], 'SZ', '399001', FakeDatetime),
                         ([], 'SOURCE_EMPTY'))
        with self.assertRaisesRegex(ValueError, 'Invalid official index bar'):
            convert_bars([bar(20240307, high=2999.0)], 'SZ', '399001', FakeDatetime)
        with self.assertRaisesRegex(ValueError, 'unordered or duplicate'):
            convert_bars([bar(20240307), bar(20240307)], 'SZ', '399001', FakeDatetime)
        first = date(2024, 3, 8)
        full_page = [bar(int((first + timedelta(days=i)).strftime('%Y%m%d')))
                     for i in range(800)]
        with self.assertRaisesRegex(ValueError, 'does not reach requested start'):
            convert_bars(full_page, 'SZ', '399001', FakeDatetime)

    def test_invalid_numeric_bar_before_requested_window_does_not_block_capture(self):
        rows, status = convert_bars([bar(20230725, high=0), bar(20240307)],
                                    'SH', '880006', FakeDatetime)
        self.assertEqual(status, 'BARS')
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['date'], 202403070000)


if __name__ == '__main__':
    unittest.main()
