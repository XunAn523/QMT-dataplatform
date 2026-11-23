import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from historical.hikyuu.ingest.collect_terminal_minute_chunk import process
from historical.hikyuu.ingest.terminal_minute_chunk_bundle import bundle_files, load_chunk
from unittest.mock import Mock


class ChunkBundleTests(unittest.TestCase):
    def test_market_quarter_preserves_index_source_volume_and_binds_policy(self):
        api, frame = Mock(), Mock()
        frame.columns = ['time', 'open', 'high', 'low', 'close', 'volume', 'amount']
        frame.to_csv.return_value = ('source_index,time,open,high,low,close,volume,amount\n'
            '20240306093000,1709688600000,12.17,12.44,12.03,12.14,123,121700\n')
        api.get_local_data.return_value = {'000001.SH': frame}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = process(api, '000001.SH', '20240101', '20240306', root, market_quarter=True)
            (root / 'manifest.json').write_text(json.dumps(report))
            files = bundle_files(root / 'manifest.json')
            bundle = json.loads(files['bundle.json'])
            self.assertEqual(bundle['schema'], 'hikyuu-terminal-minute-quarter-v1')
            dest = root / 'received'
            dest.mkdir()
            for name, data in files.items():
                (dest / name).write_bytes(data)
            _, _, rows = load_chunk(dest, hashlib.sha256(files['bundle.json']).hexdigest())
            self.assertEqual(rows[0]['volume'], 123000)
            bundle['schema'] = 'hikyuu-terminal-minute-chunk-v1'
            payload = json.dumps(bundle, sort_keys=True, indent=2).encode()
            (dest / 'bundle.json').write_bytes(payload)
            with self.assertRaisesRegex(ValueError, 'schema and chunk policy'):
                load_chunk(dest, hashlib.sha256(payload).hexdigest())

    def test_quarter_cannot_expand_outside_reviewed_scope(self):
        api = Mock()
        with tempfile.TemporaryDirectory() as tmp, self.assertRaisesRegex(ValueError, 'frozen market quarter'):
            process(api, '000001.SH', '20240101', '20240307', Path(tmp), market_quarter=True)
        api.download_history_data.assert_not_called()

    def test_end_to_end_recomputes_and_detects_tampering(self):
        api, frame = Mock(), Mock()
        frame.columns = ['time', 'open', 'high', 'low', 'close', 'volume', 'amount']
        frame.to_csv.return_value = ('source_index,time,open,high,low,close,volume,amount\n'
            '20240306093000,1709688600000,12.17,12.44,12.03,12.14,100,121700\n')
        api.get_local_data.return_value = {'600519.SH': frame}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = process(api, '600519.SH', '20240301', '20240306', root)
            (root / 'manifest.json').write_text(json.dumps(report))
            files = bundle_files(root / 'manifest.json')
            dest = root / 'received'
            dest.mkdir()
            for name, data in files.items():
                (dest / name).write_bytes(data)
            digest = hashlib.sha256(files['bundle.json']).hexdigest()
            _, _, rows = load_chunk(dest, digest)
            self.assertEqual(len(rows), 1)
            (dest / 'min_k-candidate.jsonl').write_bytes(b'bad')
            with self.assertRaisesRegex(ValueError, 'changed'):
                load_chunk(dest, digest)


if __name__ == '__main__':
    unittest.main()
