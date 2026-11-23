import hashlib
from pathlib import Path
import tempfile
import unittest
from historical.hikyuu.ingest.terminal_minute_cache_bundle import build_cache_bundle, load_cache_bundle


class CacheBundleTests(unittest.TestCase):
    def test_stable_verified_snapshot_rechecks_hash_and_identity(self):
        raw = (b'source_index,time,open,high,low,close,volume,amount\n'
               b'20240306093000,1709688600000,12.17,12.44,12.03,12.14,100,121700\n')
        report = dict(status='CACHE_COVERAGE_INSPECTED_NO_DELETION', production_writes=False,
            cache_deleted=False, market_data_downloaded=False, file_stable=True,
            ack_verified=True, cached_rows=1, code='600519.SH')
        files = build_cache_bundle(report, raw)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, data in files.items():
                (root/name).write_bytes(data)
            _, rows = load_cache_bundle(root, hashlib.sha256(files['bundle.json']).hexdigest())
            self.assertEqual(len(rows), 1)
            (root/'cache-raw.csv').write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError, 'changed'):
                load_cache_bundle(root, hashlib.sha256(files['bundle.json']).hexdigest())

    def test_unstable_snapshot_is_never_published(self):
        with self.assertRaisesRegex(ValueError, 'Stable cache'):
            build_cache_bundle(dict(file_stable=False), b'')


if __name__ == '__main__':
    unittest.main()
