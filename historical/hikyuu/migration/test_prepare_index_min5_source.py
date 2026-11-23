"""Combined 5-minute index source/preflight tests."""
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from prepare_index_min5_source import (
    console, load_archive_snapshot, sha256_file, storage_capacity,
    validate_tail_receipts, write_jsonl)


class IndexMin5SourceTests(unittest.TestCase):
    def test_jsonl_writer_and_file_hash_agree(self):
        rows = [dict(a=1), dict(a=2)]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'rows.jsonl'
            digest = write_jsonl(path, rows)
            self.assertEqual(digest, sha256_file(path))
            self.assertEqual([json.loads(line) for line in path.read_bytes().splitlines()],
                             rows)

    def test_generated_archive_snapshot_requires_all_identities(self):
        manifest = (json.dumps(dict(
            period='5MIN', market='BJ', code='899050', status='SCANNED',
            rows=1, first=1, last=1, source_sha256='a' * 64,
            exception_rows=0), separators=(',', ':')) + '\n').encode()
        exceptions = b''
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'manifest.jsonl').write_bytes(manifest)
            (root / 'exceptions.jsonl').write_bytes(exceptions)
            report = dict(
                status='INDEX_5MIN_ARCHIVE_MANIFEST_VERIFIED_NO_WRITES',
                production_writes=False, period='5MIN', identity_sha256='scope',
                source_identities=1, missing_identities=0, source_rows=1,
                exception_rows=0, target_rows=0, target_table='min5_k',
                manifest_sha256=sha256_file(root / 'manifest.jsonl'),
                exceptions_sha256=sha256_file(root / 'exceptions.jsonl'))
            (root / 'report.json').write_text(json.dumps(report), encoding='utf-8')
            with patch('prepare_index_min5_source.EXPECTED_IDENTITY_SHA256', 'scope'), \
                    patch('prepare_index_min5_source.ARCHIVE_IDENTITIES', 1), \
                    patch('prepare_index_min5_source.MISSING_IDENTITIES', 0), \
                    patch('prepare_index_min5_source.ARCHIVE_ROWS', 1), \
                    patch('prepare_index_min5_source.ARCHIVE_EXCEPTION_ROWS', 0):
                with self.assertRaisesRegex(ValueError, 'manifest changed'):
                    load_archive_snapshot(root)

    def test_capacity_requires_two_copy_headroom(self):
        db = Mock()
        db.rows.side_effect = [
            [dict(rows=1000, bytes=2000)],
            [dict(name='default', free_space=10000, total_space=20000)],
        ]
        result = storage_capacity(db, 100)
        self.assertEqual(result['estimated_one_copy_bytes'], 250)
        self.assertEqual(result['estimated_peak_bytes'], 500)
        self.assertEqual(result['capacity_headroom_bytes'], 9500)

    def test_tail_receipts_reject_none_response(self):
        details = [dict(market='SH', code='000001', status='SOURCE_NONE',
                        requests=2, error=None)]
        with self.assertRaisesRegex(ValueError, 'failed exact validation'):
            validate_tail_receipts(
                details, [('SH', '000001')], 2, expected_identities=1)

    def test_console_omits_per_identity_details(self):
        report = dict(
            status='OK', production_writes=False, archive_rows=1, tail_rows=2,
            source_rows=3, source_rows_by_market={'BJ': 3},
            coverage={'COMPOSED': 1}, source_statuses={'TAIL_BARS': 1},
            source_requests=2, source_errors=0,
            archive_manifest_sha256='a', archive_exceptions_sha256='b',
            tail_candidate_sha256='c', tail_exceptions_sha256='d',
            composed_manifest_sha256='e', live_rows=0,
            stage_table_exists=False, estimated_peak_bytes=100,
            capacity_headroom_bytes=200, report_directory='/tmp/run',
            per_index=[1, 2, 3])
        stream = io.StringIO()
        with patch('sys.stdout', stream):
            console(report)
        output = json.loads(stream.getvalue())
        self.assertNotIn('per_index', output)
        self.assertEqual(output['source_rows'], 3)


if __name__ == '__main__':
    unittest.main()
