import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock
from historical.hikyuu.ingest.collect_terminal_minute_chunk import process
from historical.hikyuu.ingest.receive_terminal_minute_ack import verify_ack
from historical.hikyuu.ingest.terminal_minute_ack import create_ack
from historical.hikyuu.ingest.terminal_minute_chunk_bundle import bundle_files


class ReceiveAckTests(unittest.TestCase):
    def test_verifies_ack_against_exact_local_source_and_upload(self):
        api, frame = Mock(), Mock()
        frame.columns = ['time', 'open', 'high', 'low', 'close', 'volume', 'amount']
        frame.to_csv.return_value = ('source_index,time,open,high,low,close,volume,amount\n'
            '20240306093000,1709688600000,12.17,12.44,12.03,12.14,100,121700\n')
        api.get_local_data.return_value = {'600519.SH': frame}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest = process(api, '600519.SH', '20240301', '20240306', root)
            path = root/'manifest.json'
            path.write_text(json.dumps(manifest))
            digest = hashlib.sha256(bundle_files(path)['bundle.json']).hexdigest()
            upload = root/'upload.json'
            upload.write_text(json.dumps(dict(status='SAMPLE_SFTP_VERIFIED_NOT_IMPORTED', bundle_sha256=digest)))
            ack = create_ack(dict(status='MINUTE_CHUNK_VERIFIED', bundle_sha256=digest,
                code='600519.SH', start='20240301', end='20240306', source_rows=1,
                inserted_rows=1, identical_rows=0, query_id='x'))
            result = verify_ack(path, upload, json.dumps(ack).encode())
            self.assertEqual(result['status'], 'ACK_RECEIVED_AND_VERIFIED')
            self.assertFalse(result['cache_deleted'])
            (root/'1m-raw.csv').write_text('tampered')
            with self.assertRaises(ValueError):
                verify_ack(path, upload, json.dumps(ack).encode())


if __name__ == '__main__':
    unittest.main()
