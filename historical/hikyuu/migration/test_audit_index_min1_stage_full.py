"""Full 1-minute index staging audit tests."""
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from audit_index_min1_stage_full import EXPECTED, console, validate_build_receipt


class IndexMin1StageFullAuditTests(unittest.TestCase):
    def test_build_receipt_is_pinned_to_exact_market_result(self):
        expected = EXPECTED['BJ']
        report = dict(
            status='INDEX_1MIN_STAGE_MARKET_BUILT_AND_EXACTLY_VERIFIED',
            production_writes=True, market='BJ', source_rows=expected['rows'],
            source_identities=expected['identities'],
            completed_batches=expected['batches'],
            inserted_batches=expected['inserted'], reused_batches=0,
            market_rowbinary_sha256=expected['sha256'],
            stage_rows_by_market=expected['stage_rows'])
        receipts = [dict(batch=0, rows=expected['rows'],
                         source_sha256='a' * 64,
                         status='INSERTED_AND_VERIFIED')]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            report['report_directory'] = str(path)
            (path / 'report.json').write_text(json.dumps(report), encoding='utf-8')
            raw = json.dumps(receipts).encode()
            (path / 'batch-receipts.json').write_bytes(raw)
            result = validate_build_receipt('BJ', path)
        self.assertEqual(result['receipts_sha256'], hashlib.sha256(raw).hexdigest())

    def test_build_receipt_rejects_changed_hash(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / 'report.json').write_text('{}', encoding='utf-8')
            (path / 'batch-receipts.json').write_text('[]', encoding='utf-8')
            with self.assertRaisesRegex(ValueError, 'report changed'):
                validate_build_receipt('BJ', path)

    def test_console_is_compact(self):
        report = dict(status='OK', production_writes=False,
                      stage_rows_by_market={'BJ': 1},
                      build_receipts={'large': 'omitted'},
                      report_directory='/tmp/run')
        stream = io.StringIO()
        with patch('sys.stdout', stream):
            console(report)
        output = json.loads(stream.getvalue())
        self.assertNotIn('build_receipts', output)
        self.assertEqual(output['stage_rows_by_market'], {'BJ': 1})


if __name__ == '__main__':
    unittest.main()
