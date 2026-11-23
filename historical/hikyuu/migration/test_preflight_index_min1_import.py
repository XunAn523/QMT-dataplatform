"""1-minute index import preflight tests."""
from collections import Counter
import hashlib
import io
import json
import unittest
from unittest.mock import Mock, patch

from preflight_index_min1_import import (
    EXPECTED_CANDIDATE_SHA256, EXPECTED_EXCEPTIONS_SHA256,
    EXPECTED_MANIFEST_SHA256, EXPECTED_ROWS, capacity, console,
    validate_composed)


def fixture():
    archive = {
        ('SH', '000001'): dict(status='SCANNED', rows=2, first=1, last=2,
                               source_sha256='a', exception_rows=1),
        ('SZ', '980018'): dict(status='NODE_MISSING', rows=0, first=None,
                               last=None, source_sha256=None, exception_rows=0),
    }
    tail = [
        dict(market='SH', code='000001', status='TAIL_BARS', rows=1,
             first=3, last=3, ohlc_exception_rows=1),
        dict(market='SZ', code='980018', status='SOURCE_EMPTY', rows=0,
             first=None, last=None, ohlc_exception_rows=0),
    ]
    manifest = [
        dict(market='SH', code='000001', coverage='COMPOSED',
             archive_status='SCANNED', archive_rows=2, archive_first=1,
             archive_last=2, archive_sha256='a', tail_status='TAIL_BARS',
             tail_rows=1, tail_first=3, tail_last=3,
             archive_ohlc_exceptions=1, tail_ohlc_exceptions=1),
        dict(market='SZ', code='980018', coverage='UNAVAILABLE',
             archive_status='NODE_MISSING', archive_rows=0, archive_first=None,
             archive_last=None, archive_sha256=None, tail_status='SOURCE_EMPTY',
             tail_rows=0, tail_first=None, tail_last=None,
             archive_ohlc_exceptions=0, tail_ohlc_exceptions=0),
    ]
    raw = b''.join((json.dumps(row, separators=(',', ':')) + '\n').encode()
                   for row in manifest)
    report = dict(
        status='INDEX_1MIN_COMPOSED_SOURCE_VERIFIED_WITH_EXPLICIT_GAPS_NO_WRITES',
        production_writes=False, archive_rows=2, tail_rows=1, composed_rows=3,
        coverage=dict(COMPOSED=1, UNAVAILABLE=1),
        combined_ohlc_exception_rows=2,
        tail_candidate_sha256=EXPECTED_CANDIDATE_SHA256,
        tail_exceptions_sha256=EXPECTED_EXCEPTIONS_SHA256,
        archive_manifest_sha256='archive',
        composed_manifest_sha256=hashlib.sha256(raw).hexdigest())
    return report, raw, archive, tail


class IndexMin1PreflightTests(unittest.TestCase):
    def test_composed_manifest_reconciles_pinned_components(self):
        report, raw, archive, tail = fixture()
        with patch('preflight_index_min1_import.EXPECTED_MANIFEST_SHA256',
                   hashlib.sha256(raw).hexdigest()), \
                patch('preflight_index_min1_import.EXPECTED_ARCHIVE_MANIFEST_SHA256',
                      'archive'), \
                patch('preflight_index_min1_import.EXPECTED_IDENTITIES', 2), \
                patch('preflight_index_min1_import.EXPECTED_ARCHIVE_ROWS', 2), \
                patch('preflight_index_min1_import.EXPECTED_TAIL_ROWS', 1), \
                patch('preflight_index_min1_import.EXPECTED_ROWS', 3), \
                patch('preflight_index_min1_import.EXPECTED_COVERAGE',
                      Counter(COMPOSED=1, UNAVAILABLE=1)), \
                patch('preflight_index_min1_import.EXPECTED_EXCEPTIONS', 2):
            rows, by_market = validate_composed(report, raw, archive, tail)
        self.assertEqual(len(rows), 2)
        self.assertEqual(by_market, {'SH': 3, 'SZ': 0})

    def test_composed_manifest_rejects_component_difference(self):
        report, raw, archive, tail = fixture()
        tail[0]['rows'] = 2
        with patch('preflight_index_min1_import.EXPECTED_MANIFEST_SHA256',
                   hashlib.sha256(raw).hexdigest()), \
                patch('preflight_index_min1_import.EXPECTED_ARCHIVE_MANIFEST_SHA256',
                      'archive'), \
                patch('preflight_index_min1_import.EXPECTED_IDENTITIES', 2), \
                patch('preflight_index_min1_import.EXPECTED_ARCHIVE_ROWS', 2), \
                patch('preflight_index_min1_import.EXPECTED_TAIL_ROWS', 1), \
                patch('preflight_index_min1_import.EXPECTED_ROWS', 3), \
                patch('preflight_index_min1_import.EXPECTED_COVERAGE',
                      Counter(COMPOSED=1, UNAVAILABLE=1)), \
                patch('preflight_index_min1_import.EXPECTED_EXCEPTIONS', 2):
            with self.assertRaisesRegex(ValueError, 'differs'):
                validate_composed(report, raw, archive, tail)

    def test_capacity_uses_measured_compression_and_two_copies(self):
        db = Mock()
        db.rows.side_effect = [
            [dict(rows=1000, bytes=2000)],
            [dict(name='default', path='/var/lib/clickhouse/',
                  free_space=10000, total_space=20000)],
        ]
        result = capacity(db, 1000)
        self.assertEqual(result['estimated_one_copy_bytes'], 2500)
        self.assertEqual(result['estimated_peak_bytes'], 5000)
        self.assertEqual(result['capacity_headroom_bytes'], 5000)

    def test_console_is_compact(self):
        report = dict(status='OK', production_writes=False,
                      source_rows=EXPECTED_ROWS, source_rows_by_market={'SH': 1},
                      disks=[{'path': 'omitted'}], report_directory='/tmp/run')
        stream = io.StringIO()
        with patch('sys.stdout', stream):
            console(report)
        output = json.loads(stream.getvalue())
        self.assertNotIn('disks', output)
        self.assertEqual(output['source_rows'], EXPECTED_ROWS)


if __name__ == '__main__':
    unittest.main()
