"""Pinned index-minute source manifest tests."""
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from prepare_index_minute_archive_manifest import (build_manifest, console,
                                                   target_state,
                                                   validate_exceptions,
                                                   validate_quality_report)


class IndexMinuteSourceTests(unittest.TestCase):
    def quality_fixture(self, root, *, extra_problem=0):
        rows = [
            dict(period='1MIN', market='BJ', code='899050', status='SCANNED',
                 rows=2, first=202403070931, last=202403070932,
                 source_sha256='a' * 64,
                 problems=dict(bad_ohlc=1, ohlc_low_above_close=1,
                               ohlc_high_below_close=0,
                               duplicate_or_unordered=extra_problem)),
            dict(period='1MIN', market='SZ', code='970070', status='NODE_MISSING',
                 rows=0, first=None, last=None, source_sha256=None,
                 problems={}, examples=[]),
        ]
        report = dict(status='INDEX_ARCHIVE_QUALITY_ISSUES_FOUND_NO_DATABASE_WRITES',
                      production_writes=False, identity_sha256='scope',
                      index_identities=2)
        (root / 'report.json').write_text(json.dumps(report), encoding='utf-8')
        (root / 'per-index.jsonl').write_text(
            ''.join(json.dumps(row) + '\n' for row in rows), encoding='utf-8')
        return rows

    def test_quality_manifest_accepts_only_reviewed_close_exception(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.quality_fixture(root)
            config = dict(table='min_k', uuid='u', source_identities=1,
                          missing_identities=1, source_rows=2, exception_rows=1)
            with patch('prepare_index_minute_archive_manifest.EXPECTED_IDENTITY_SHA256', 'scope'), \
                    patch('prepare_index_minute_archive_manifest.EXPECTED_IDENTITIES', 2), \
                    patch.dict('prepare_index_minute_archive_manifest.CONFIG', {'1MIN': config}, clear=True):
                rows, digest = validate_quality_report('1MIN', root)
        content, manifest_sha = build_manifest('1MIN', rows)
        self.assertEqual(len(rows), 2)
        self.assertEqual(len(digest), 64)
        self.assertEqual(len(manifest_sha), 64)
        self.assertNotIn(b'examples', content)

    def test_quality_manifest_rejects_unreviewed_problem(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.quality_fixture(root, extra_problem=1)
            config = dict(table='min_k', uuid='u', source_identities=1,
                          missing_identities=1, source_rows=2, exception_rows=1)
            with patch('prepare_index_minute_archive_manifest.EXPECTED_IDENTITY_SHA256', 'scope'), \
                    patch('prepare_index_minute_archive_manifest.EXPECTED_IDENTITIES', 2), \
                    patch.dict('prepare_index_minute_archive_manifest.CONFIG', {'1MIN': config}, clear=True):
                with self.assertRaisesRegex(ValueError, 'outside the reviewed'):
                    validate_quality_report('1MIN', root)

    def test_exception_details_must_match_per_identity_counts(self):
        quality = [dict(market='BJ', code='899050',
                        problems=dict(bad_ohlc=1))]
        exception = dict(period='1MIN', market='BJ', code='899050',
                         datetime=202403071500, direction='close_below_low', delta=1)
        content = (json.dumps(exception, separators=(',', ':')) + '\n').encode()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'exceptions.jsonl').write_bytes(content)
            report = dict(status='INDEX_ARCHIVE_OHLC_EXCEPTIONS_DIAGNOSED_NO_WRITES',
                          production_writes=False, identity_sha256='scope',
                          exception_rows=725,
                          exceptions_sha256=__import__('hashlib').sha256(content).hexdigest())
            (root / 'report.json').write_text(json.dumps(report), encoding='utf-8')
            config = dict(exception_rows=1)
            with patch('prepare_index_minute_archive_manifest.EXPECTED_IDENTITY_SHA256', 'scope'), \
                    patch('prepare_index_minute_archive_manifest.EXPECTED_EXCEPTION_SET_SHA256',
                          report['exceptions_sha256']), \
                    patch.dict('prepare_index_minute_archive_manifest.CONFIG', {'1MIN': config}, clear=True):
                selected, digest = validate_exceptions('1MIN', quality, root)
        self.assertEqual(selected, content)
        self.assertEqual(digest, report['exceptions_sha256'])

    def test_target_state_requires_exact_empty_official_table(self):
        db = Mock()
        db.rows.side_effect = [
            [dict(engine='MergeTree', create_table_query='ORDER BY (market, code, date)',
                  uuid='u')],
            [dict(name=name, type=kind) for name, kind in
             [('market', 'String'), ('code', 'String'), ('date', 'DateTime'),
              ('open', 'UInt32'), ('high', 'UInt32'), ('low', 'UInt32'),
              ('close', 'UInt32'), ('amount', 'UInt64'), ('volume', 'UInt64')]],
            [dict(n=0)], [dict(rows=0, identities=0)],
        ]
        config = dict(table='min_k', uuid='u')
        with patch.dict('prepare_index_minute_archive_manifest.CONFIG', {'1MIN': config}, clear=True):
            result = target_state(db, '1MIN', [('BJ', '899050')])
        self.assertEqual(result, dict(table='min_k', rows=0, identities=0))
        self.assertTrue(db.rows.call_args_list[-1].kwargs['target_scan'])

    def test_console_is_summary_only(self):
        report = dict(status='OK', production_writes=False, period='1MIN',
                      source_identities=1, missing_identities=1, source_rows=2,
                      exception_rows=1, manifest_sha256='m', exceptions_sha256='e',
                      target_rows=0, report_directory='/tmp/report',
                      conversion={'amount': 'x1000'}, source_policy='details')
        stream = io.StringIO()
        with patch('sys.stdout', stream):
            console(report)
        output = json.loads(stream.getvalue())
        self.assertNotIn('conversion', output)
        self.assertNotIn('source_policy', output)
        self.assertEqual(output['source_rows'], 2)


if __name__ == '__main__':
    unittest.main()
