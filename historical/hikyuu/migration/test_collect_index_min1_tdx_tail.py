"""Official 1-minute index tail capture tests."""
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collect_index_min1_tdx_tail import (capture_identity, console,
                                         convert_page, load_archive_manifest,
                                         validate_overlap)


class FakeDatetime:
    def __init__(self, value):
        self.value = value

    def timestamp_utc(self):
        return self.value * 1000000


def bar(stamp, **changes):
    day, clock = stamp // 10000, stamp % 10000
    row = dict(year=day // 10000, month=day // 100 % 100, day=day % 100,
               hour=clock // 100, minute=clock % 100,
               open=3000.125, high=3001.25, low=2999.5, close=3000.5,
               amount=1234.9, vol=567.125)
    row.update(changes)
    return row


class FakeAPI:
    def __init__(self, pages, sentinel=None):
        self.pages = pages
        self.sentinel = sentinel
        self.offsets = []
        self.categories = []

    def get_index_bars(self, category, _market, code, offset, _count):
        self.categories.append(category)
        if code == '000001' and _count == 1 and self.sentinel is not None:
            return self.sentinel
        self.offsets.append(offset)
        return self.pages[offset]


class IndexMinuteTailTests(unittest.TestCase):
    def test_page_conversion_clips_and_uses_official_encoding(self):
        converted = convert_page([bar(202403060931), bar(202403070931),
                                  bar(202610091500), bar(202610101000)],
                                 'SH', '000001', FakeDatetime)
        stamps, rows = converted
        self.assertEqual(stamps[0], 202403060931)
        self.assertEqual([stamp for stamp, _, _ in rows],
                         [202403070931, 202610091500])
        self.assertEqual(rows[0][1], dict(
            market='SH', code='000001', date=202403070931,
            open=3000125, high=3001250, low=2999500, close=3000500,
            amount=1234, volume=567125))
        self.assertIsNone(rows[0][2])

    def test_page_conversion_preserves_and_records_close_outside_range(self):
        _, rows = convert_page([bar(202610081500, close=3001.26)],
                               'SH', '000007', FakeDatetime)
        self.assertEqual(rows[0][1]['close'], 3001260)
        self.assertEqual(rows[0][2]['direction'], 'close_above_high')
        self.assertEqual(rows[0][2]['delta'], 10)

    def test_page_conversion_rejects_other_ohlc_failure(self):
        with self.assertRaisesRegex(ValueError, 'Invalid official'):
            convert_page([bar(202610081500, open=2999.0, low=2999.5)],
                         'SH', '000007', FakeDatetime)

    def test_capture_stops_after_archive_overlap_and_keeps_only_tail(self):
        pages = {
            0: [bar(202609171001), bar(202609171002, close=3001.26)],
            2: [bar(202609161500), bar(202609170931)],
        }
        api = FakeAPI(pages)
        prices = dict(open=3000125, high=3001250, low=2999500, close=3000500)
        with patch('collect_index_min1_tdx_tail.PAGE_SIZE', 2):
            rows, status, requests, overlap, exceptions = capture_identity(
                api, 'SH', '000001', 202609161500, prices, FakeDatetime)
        self.assertEqual(status, 'TAIL_BARS')
        self.assertEqual(requests, 2)
        self.assertTrue(overlap)
        self.assertEqual(api.offsets, [0, 2])
        self.assertEqual(api.categories, [8, 8])
        self.assertEqual([row['date'] for row in rows],
                         [202609170931, 202609171001, 202609171002])
        self.assertEqual([(row['datetime'], row['direction']) for row in exceptions],
                         [(202609171002, 'close_above_high')])

    def test_capture_accepts_official_five_minute_category(self):
        api = FakeAPI({0: [bar(202609161500), bar(202609170935)]})
        prices = dict(open=3000125, high=3001250, low=2999500, close=3000500)
        rows, status, requests, overlap, exceptions = capture_identity(
            api, 'SH', '000001', 202609161500, prices, FakeDatetime,
            category=0)
        self.assertEqual((status, requests, overlap, exceptions),
                         ('TAIL_BARS', 1, True, []))
        self.assertEqual([row['date'] for row in rows], [202609170935])
        self.assertEqual(api.categories, [0])

    def test_capture_rejects_newer_rows_without_archive_overlap(self):
        api = FakeAPI({0: [bar(202609171001)], 800: []})
        prices = dict(open=3000125, high=3001250, low=2999500, close=3000500)
        with self.assertRaisesRegex(ValueError, 'does not overlap') as raised:
            capture_identity(api, 'SH', '000001', 202609161500,
                             prices, FakeDatetime)
        self.assertEqual(raised.exception.requests, 1)

    def test_capture_stops_when_none_response_fails_sentinel(self):
        api = FakeAPI({0: None}, sentinel=[])
        with self.assertRaisesRegex(ConnectionError, 'sentinel failed'):
            capture_identity(api, 'SZ', '399001', None, None, FakeDatetime)

    def test_overlap_uses_official_one_percent_price_gate(self):
        saved = dict(open=1000, high=1100, low=900, close=1050)
        validate_overlap(saved, dict(open=1009, high=1109, low=891, close=1059))
        with self.assertRaisesRegex(ValueError, 'open'):
            validate_overlap(saved, dict(open=1011, high=1100, low=900, close=1050))

    def test_pinned_archive_manifest_guards_hashes(self):
        rows = [dict(period='1MIN', market='BJ', code='899050', status='SCANNED',
                     rows=1, first=202403070931, last=202609161500,
                     source_sha256='a' * 64, exception_rows=0),
                dict(period='1MIN', market='SZ', code='970070', status='NODE_MISSING',
                     rows=0, first=None, last=None,
                     source_sha256=None, exception_rows=0)]
        manifest = ''.join(json.dumps(row, separators=(',', ':')) + '\n'
                           for row in rows).encode()
        exceptions = b'exception\n'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'manifest.jsonl').write_bytes(manifest)
            (root / 'exceptions.jsonl').write_bytes(exceptions)
            report = dict(status='INDEX_1MIN_ARCHIVE_MANIFEST_VERIFIED_NO_WRITES',
                          production_writes=False, period='1MIN',
                          identity_sha256='scope', source_identities=1,
                          missing_identities=1, source_rows=1,
                          exception_rows=520, target_rows=0,
                          manifest_sha256=hashlib.sha256(manifest).hexdigest(),
                          exceptions_sha256=hashlib.sha256(exceptions).hexdigest())
            (root / 'report.json').write_text(json.dumps(report), encoding='utf-8')
            with patch('collect_index_min1_tdx_tail.EXPECTED_IDENTITY_SHA256', 'scope'), \
                    patch('collect_index_min1_tdx_tail.EXPECTED_ARCHIVE_MANIFEST_SHA256',
                          report['manifest_sha256']), \
                    patch('collect_index_min1_tdx_tail.EXPECTED_ARCHIVE_EXCEPTIONS_SHA256',
                          report['exceptions_sha256']):
                # Production requires all 575 identities; the malformed fixture must stop.
                with self.assertRaisesRegex(ValueError, 'changed'):
                    load_archive_manifest(root)

    def test_console_omits_per_identity_details(self):
        report = dict(status='OK', production_writes=False, source_requests=2,
                      source_statuses={'TAIL_BARS': 1}, tail_rows=3,
                      tail_rows_by_market={'SH': 3}, overlap_verified_identities=1,
                      candidate_sha256='hash', source_errors=0,
                      ohlc_exception_rows=9, ohlc_exception_identities=4,
                      ohlc_exceptions_sha256='exceptions',
                      ohlc_by_clock={str(value): value for value in range(8)},
                      report_directory='/tmp/report', per_index=[1, 2, 3])
        stream = io.StringIO()
        with patch('sys.stdout', stream):
            console(report)
        output = json.loads(stream.getvalue())
        self.assertNotIn('per_index', output)
        self.assertEqual(output['tail_rows'], 3)
        self.assertEqual(len(output['ohlc_by_clock_top']), 5)


if __name__ == '__main__':
    unittest.main()
