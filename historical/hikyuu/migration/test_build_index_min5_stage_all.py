"""5-minute all-market staging build tests."""
from collections import Counter
import datetime as dt
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

from build_index_min5_stage_all import (
    ROW, classify_batch, compact_to_epoch, console, encode_archive_data,
    encode_tail_row, table_allowed)
from preflight_index_min5_import import load_source


class IndexMin5StageAllTests(unittest.TestCase):
    def test_archive_and_tail_encoding_match_clickhouse_contract(self):
        import numpy as np

        dtype = np.dtype([
            ('datetime', '<u8'), ('openPrice', '<u4'), ('highPrice', '<u4'),
            ('lowPrice', '<u4'), ('closePrice', '<u4'),
            ('transAmount', '<u8'), ('transCount', '<u8')])
        data = np.array([(202403070935, 1000, 1020, 990, 1010, 12, 34)],
                        dtype=dtype)
        epoch = int(dt.datetime(2024, 3, 7, 9, 35,
                                tzinfo=ZoneInfo('Asia/Shanghai')).timestamp())
        expected = ROW.pack(2, b'SH', 6, b'000001', epoch,
                            1000, 1020, 990, 1010, 12000, 34000)
        self.assertEqual(encode_archive_data(data, 'SH', '000001', np), expected)
        tail = dict(market='SH', code='000001', date=epoch, open=1000,
                    high=1020, low=990, close=1010, amount=12, volume=34)
        self.assertEqual(encode_tail_row(tail),
                         ROW.pack(2, b'SH', 6, b'000001', epoch,
                                  1000, 1020, 990, 1010, 12, 34))
        self.assertEqual(compact_to_epoch(
            np.array([202403070935]), np).tolist(), [epoch])

    def source_fixture(self, root):
        row = dict(
            market='BJ', code='899050', coverage='COMPOSED',
            archive_status='SCANNED', archive_rows=1,
            archive_first=202403070935, archive_last=202403070935,
            archive_sha256='a' * 64, tail_status='TAIL_BARS', tail_rows=1,
            tail_first=1, tail_last=1, archive_ohlc_exceptions=0,
            tail_ohlc_exceptions=0)
        manifest = (json.dumps(row, separators=(',', ':')) + '\n').encode()
        candidate = b'candidate\n'
        exceptions = b''
        (root / 'manifest.jsonl').write_bytes(manifest)
        (root / 'candidate.jsonl').write_bytes(candidate)
        (root / 'ohlc-exceptions.jsonl').write_bytes(exceptions)
        report = dict(
            status='INDEX_5MIN_SOURCE_AND_IMPORT_PREFLIGHT_VERIFIED_NO_WRITES',
            production_writes=False, archive_rows=1, tail_rows=1,
            tail_rows_by_market={'BJ': 1}, source_rows=2,
            source_rows_by_market={'BJ': 2}, coverage={'COMPOSED': 1},
            source_statuses={'TAIL_BARS': 1}, source_errors=0,
            archive_ohlc_exception_rows=0, tail_ohlc_exception_rows=0,
            combined_ohlc_exception_rows=0,
            tail_candidate_sha256=hashlib.sha256(candidate).hexdigest(),
            tail_exceptions_sha256=hashlib.sha256(exceptions).hexdigest(),
            composed_manifest_sha256=hashlib.sha256(manifest).hexdigest(),
            live_rows=0, stage_table_exists=False, capacity_headroom_bytes=1,
            report_directory=str(root))
        (root / 'report.json').write_text(json.dumps(report), encoding='utf-8')
        return manifest, candidate, exceptions

    def test_pinned_source_contract_accepts_exact_fixture(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest, candidate, exceptions = self.source_fixture(root)
            with patch.multiple(
                    'preflight_index_min5_import', SOURCE=root,
                    EXPECTED_MANIFEST_SHA256=hashlib.sha256(manifest).hexdigest(),
                    EXPECTED_CANDIDATE_SHA256=hashlib.sha256(candidate).hexdigest(),
                    EXPECTED_EXCEPTIONS_SHA256=hashlib.sha256(exceptions).hexdigest(),
                    EXPECTED_IDENTITIES=1, EXPECTED_ARCHIVE_ROWS=1,
                    EXPECTED_TAIL_ROWS=1, EXPECTED_ROWS=2,
                    EXPECTED_ROWS_BY_MARKET={'BJ': 2},
                    EXPECTED_TAIL_ROWS_BY_MARKET={'BJ': 1},
                    EXPECTED_SOURCE_STATUSES={'TAIL_BARS': 1},
                    EXPECTED_COVERAGE=Counter(COMPOSED=1),
                    EXPECTED_ARCHIVE_EXCEPTIONS=0,
                    EXPECTED_TAIL_EXCEPTIONS=0,
                    EXPECTED_EXCEPTIONS=0):
                rows, totals = load_source()
            self.assertEqual(len(rows), 1)
            self.assertEqual(totals, {'BJ': 2})

    def test_pinned_source_contract_rejects_changed_candidate(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest, candidate, exceptions = self.source_fixture(root)
            (root / 'candidate.jsonl').write_bytes(b'changed\n')
            with patch.multiple(
                    'preflight_index_min5_import', SOURCE=root,
                    EXPECTED_MANIFEST_SHA256=hashlib.sha256(manifest).hexdigest(),
                    EXPECTED_CANDIDATE_SHA256=hashlib.sha256(candidate).hexdigest(),
                    EXPECTED_EXCEPTIONS_SHA256=hashlib.sha256(exceptions).hexdigest(),
                    EXPECTED_IDENTITIES=1, EXPECTED_ARCHIVE_ROWS=1,
                    EXPECTED_TAIL_ROWS=1, EXPECTED_ROWS=2,
                    EXPECTED_ROWS_BY_MARKET={'BJ': 2},
                    EXPECTED_TAIL_ROWS_BY_MARKET={'BJ': 1},
                    EXPECTED_SOURCE_STATUSES={'TAIL_BARS': 1},
                    EXPECTED_COVERAGE=Counter(COMPOSED=1),
                    EXPECTED_ARCHIVE_EXCEPTIONS=0,
                    EXPECTED_TAIL_EXCEPTIONS=0,
                    EXPECTED_EXCEPTIONS=0):
                with self.assertRaisesRegex(ValueError, 'source changed'):
                    load_source()

    def test_batch_reconciliation_never_blindly_retries(self):
        digest = hashlib.sha256(b'row').hexdigest()
        self.assertEqual(classify_batch(0, 0, hashlib.sha256(b'').hexdigest(),
                                        1, 3, digest, False), 'EMPTY')
        with self.assertRaisesRegex(ValueError, 'attempted'):
            classify_batch(0, 0, hashlib.sha256(b'').hexdigest(),
                           1, 3, digest, True)

    def test_table_guard_and_compact_console(self):
        self.assertEqual(table_allowed('min5_k'), 'min5_k')
        with self.assertRaisesRegex(ValueError, 'Unsafe'):
            table_allowed('min_k')
        report = dict(status='OK', production_writes=True, source_rows=2,
                      market_report_directories={'large': 'omitted'},
                      report_directory='/tmp/run')
        stream = io.StringIO()
        with patch('sys.stdout', stream):
            console(report)
        output = json.loads(stream.getvalue())
        self.assertNotIn('market_report_directories', output)


if __name__ == '__main__':
    unittest.main()
