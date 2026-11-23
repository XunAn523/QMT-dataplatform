"""Composed 1-minute index source audit tests."""
from collections import Counter
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from audit_index_min1_composed_source import (
    compose_manifest, console, exception_index, scan_candidate)


class FakeDatetime:
    def __init__(self, value):
        self.value = value

    def timestamp_utc(self):
        return self.value * 1000000


def candidate(date=202609170931, **changes):
    row = dict(market='SH', code='000001', date=date,
               open=1000, high=1020, low=990, close=1010,
               amount=100, volume=200)
    row.update(changes)
    return row


class ComposedSourceAuditTests(unittest.TestCase):
    def test_candidate_requires_exact_exception_set(self):
        raw = [dict(market='SH', code='000001', datetime=202609171500,
                    open=1000, high=1020, low=990, close=1030,
                    direction='close_above_high', delta=10,
                    relative_ppm=round(10 * 1000000 / 1030, 4))]
        exceptions, _ = exception_index(raw, FakeDatetime)
        archive = {('SH', '000001'): dict(last=202609161500)}
        rows = [candidate(), candidate(202609171500, close=1030)]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'candidate.jsonl'
            path.write_text(''.join(json.dumps(row) + '\n' for row in rows),
                            encoding='utf-8')
            total, counts, first, last = scan_candidate(
                path, archive, exceptions, FakeDatetime)
        self.assertEqual(total, 2)
        self.assertEqual(counts[('SH', '000001')], 2)
        self.assertEqual(first[('SH', '000001')], 202609170931)
        self.assertEqual(last[('SH', '000001')], 202609171500)

    def test_candidate_rejects_unrecorded_close_outside_range(self):
        archive = {('SH', '000001'): dict(last=202609161500)}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'candidate.jsonl'
            path.write_text(json.dumps(candidate(close=1030)) + '\n', encoding='utf-8')
            with self.assertRaisesRegex(ValueError, 'exception set disagree'):
                scan_candidate(path, archive, {}, FakeDatetime)

    def test_manifest_keeps_gaps_explicit(self):
        archive = {
            ('SH', '000001'): dict(status='SCANNED', rows=2, first=1, last=2,
                                   source_sha256='a', exception_rows=1),
            ('SZ', '980018'): dict(status='NODE_MISSING', rows=0, first=None,
                                   last=None, source_sha256=None, exception_rows=0),
        }
        details = [
            dict(market='SH', code='000001', archive_status='SCANNED',
                 archive_last=2, status='TAIL_BARS', requests=1, rows=1,
                 first=3, last=3, overlap_verified=True,
                 ohlc_exception_rows=1),
            dict(market='SZ', code='980018', archive_status='NODE_MISSING',
                 archive_last=None, status='SOURCE_EMPTY', requests=1, rows=0,
                 first=None, last=None, overlap_verified=False,
                 ohlc_exception_rows=0),
        ]
        manifest, coverage, archive_rows, tail_rows, exceptions = compose_manifest(
            archive, details, Counter({('SH', '000001'): 1}),
            {('SH', '000001'): 3}, {('SH', '000001'): 3},
            Counter({('SH', '000001'): 1}))
        self.assertEqual(coverage, Counter(COMPOSED=1, UNAVAILABLE=1))
        self.assertEqual((archive_rows, tail_rows, exceptions), (2, 1, 2))
        self.assertEqual(manifest[1]['coverage'], 'UNAVAILABLE')

    def test_console_caps_gap_examples(self):
        report = dict(status='OK', production_writes=False,
                      gap_examples=[{'n': value} for value in range(5)])
        stream = io.StringIO()
        with patch('sys.stdout', stream):
            console(report)
        self.assertEqual(len(json.loads(stream.getvalue())['gap_examples']), 3)


if __name__ == '__main__':
    unittest.main()
