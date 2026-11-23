"""1-minute index staging build tests."""
import datetime as dt
import hashlib
import io
import json
import struct
import unittest
from unittest.mock import patch
from types import SimpleNamespace
import urllib.parse
from zoneinfo import ZoneInfo

from build_index_min1_stage import (
    ROW, classify_batch, compact_to_epoch, console, encode_archive_data,
    encode_tail_row, http_rows)


class Response:
    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def read(self):
        return b'{"value":1}\n'


class IndexMin1StageBuildTests(unittest.TestCase):
    def test_compact_timestamp_matches_shanghai_epoch(self):
        import numpy as np

        values = np.array([202403070931, 202610091500], dtype=np.int64)
        actual = compact_to_epoch(values, np).tolist()
        expected = [int(dt.datetime(2024, 3, 7, 9, 31,
                                    tzinfo=ZoneInfo('Asia/Shanghai')).timestamp()),
                    int(dt.datetime(2026, 10, 9, 15, 0,
                                    tzinfo=ZoneInfo('Asia/Shanghai')).timestamp())]
        self.assertEqual(actual, expected)

    def test_archive_encoding_matches_rowbinary_contract(self):
        import numpy as np

        dtype = np.dtype([
            ('datetime', '<u8'), ('openPrice', '<u4'), ('highPrice', '<u4'),
            ('lowPrice', '<u4'), ('closePrice', '<u4'),
            ('transAmount', '<u8'), ('transCount', '<u8')])
        data = np.array([(202403070931, 1000, 1020, 990, 1010, 12, 34)],
                        dtype=dtype)
        epoch = int(dt.datetime(2024, 3, 7, 9, 31,
                                tzinfo=ZoneInfo('Asia/Shanghai')).timestamp())
        expected = ROW.pack(2, b'SH', 6, b'000001', epoch,
                            1000, 1020, 990, 1010, 12000, 34000)
        self.assertEqual(encode_archive_data(data, 'SH', '000001', np), expected)

    def test_tail_encoding_preserves_target_values(self):
        row = dict(market='BJ', code='899050', date=1, open=2, high=3,
                   low=1, close=4, amount=5, volume=6)
        encoded = encode_tail_row(row)
        self.assertEqual(encoded, struct.pack('<B2sB6sIIIIIQQ',
                                              2, b'BJ', 6, b'899050',
                                              1, 2, 3, 1, 4, 5, 6))

    def test_batch_classification_never_blindly_retries(self):
        digest = hashlib.sha256(b'row').hexdigest()
        self.assertEqual(classify_batch(0, 0, hashlib.sha256(b'').hexdigest(),
                                        1, 3, digest, False), 'EMPTY')
        self.assertEqual(classify_batch(1, 3, digest, 1, 3, digest, True),
                         'PRESENT')
        with self.assertRaisesRegex(ValueError, 'attempted'):
            classify_batch(0, 0, hashlib.sha256(b'').hexdigest(),
                           1, 3, digest, True)
        with self.assertRaisesRegex(ValueError, 'without'):
            classify_batch(1, 3, digest, 1, 3, digest, False)
        with self.assertRaisesRegex(ValueError, 'partial'):
            classify_batch(1, 3, 'different', 1, 3, digest, True)

    def test_large_read_sends_sql_in_post_body(self):
        captured = {}

        def open_request(request, timeout):
            captured['request'] = request
            captured['timeout'] = timeout
            return Response()

        db = SimpleNamespace(auth=dict(url='http://127.0.0.1:8123',
                                       usr='reader', pwd='secret'))
        opener = SimpleNamespace(open=open_request)
        with patch('build_index_min1_stage.urllib.request.build_opener',
                   return_value=opener):
            self.assertEqual(http_rows(db, 'SELECT 1 AS value'), [{'value': 1}])
        self.assertEqual(captured['request'].data,
                         b'SELECT 1 AS value FORMAT JSONEachRow')
        query = urllib.parse.parse_qs(
            urllib.parse.urlsplit(captured['request'].full_url).query)
        self.assertNotIn('query', query)

    def test_console_omits_batch_receipts(self):
        report = dict(status='OK', production_writes=True, market='BJ',
                      source_rows=1, batch_receipts=[{'large': 'omitted'}],
                      report_directory='/tmp/run')
        stream = io.StringIO()
        with patch('sys.stdout', stream):
            console(report)
        output = json.loads(stream.getvalue())
        self.assertNotIn('batch_receipts', output)
        self.assertEqual(output['source_rows'], 1)


if __name__ == '__main__':
    unittest.main()
