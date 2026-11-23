import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from historical.hikyuu.ingest.daily_packed_delivery import pack
from historical.hikyuu.ingest.recent_closed_bundle import load
from historical.hikyuu.ingest.recent_closed_source import bundle_files, capture
from historical.hikyuu.ingest.test_recent_closed_source import AT, PLAN, evidence, qmt_source


class RecentClosedBundleTests(unittest.TestCase):
    def test_hash_bound_bundle_encodes_only_closed_periods_and_keeps_source_volume(self):
        report, raw = capture(qmt_source(), '600900.SH', PLAN, evidence(), AT)
        files = bundle_files(report, raw)
        digest = hashlib.sha256(files['bundle.json']).hexdigest()
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            path = Path(tmp) / ('packed_' + digest + '.zip')
            path.write_bytes(pack(files))
            recovered, candidates, reviews = load(path, digest, PLAN, evidence())
            self.assertEqual(len(candidates), 5)
            self.assertEqual(reviews, [])
            self.assertTrue(all(value['row']['volume'] == 100000 for value in candidates.values()))
            self.assertFalse(recovered['historical_asof_verified'])

    def test_changed_source_bytes_cannot_pass_the_original_digest(self):
        report, raw = capture(qmt_source(), '600900.SH', PLAN, evidence(), AT)
        files = bundle_files(report, raw)
        digest = hashlib.sha256(files['bundle.json']).hexdigest()
        files['1w-raw.csv'] += b'corrupt'
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            path = Path(tmp) / ('packed_' + digest + '.zip')
            path.write_bytes(pack(files))
            with self.assertRaisesRegex(ValueError, 'digest differs'):
                load(path, digest, PLAN, evidence())

    def test_exact_integer_timestamps_serialized_as_floats_are_accepted(self):
        api = qmt_source()
        original = api.get_market_data_ex.side_effect
        def get(*args, **kwargs):
            result = original(*args, **kwargs)
            result['600900.SH']['time'] = result['600900.SH']['time'].astype(float)
            return result
        api.get_market_data_ex.side_effect = get
        report, raw = capture(api, '600900.SH', PLAN, evidence(), AT)
        files = bundle_files(report, raw)
        digest = hashlib.sha256(files['bundle.json']).hexdigest()
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            path = Path(tmp) / ('packed_' + digest + '.zip')
            path.write_bytes(pack(files))
            _, candidates, reviews = load(path, digest, PLAN, evidence())
            self.assertEqual(len(candidates), 5)
            self.assertEqual(reviews, [])


if __name__ == '__main__':
    unittest.main()
