import csv
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest

from historical.hikyuu.ingest.prepare_terminal_sample import TABLES, convert
from historical.hikyuu.ingest.verify_terminal_isolated import load_bundle


class IsolatedInputTests(unittest.TestCase):
    def test_one_minute_bundle_is_recomputed_and_accepts_no_other_period(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.fixture(root)
            bundle = json.loads((root / 'bundle.json').read_text())
            bundle['schema'] = 'hikyuu-terminal-minute-sample-v1'
            bundle['files'] = {k: v for k, v in bundle['files'].items()
                               if k in ('source-manifest.json', 'candidate-report.json',
                                        '1m-raw.csv', 'min_k-candidate.jsonl')}
            payload = json.dumps(bundle).encode()
            (root / 'bundle.json').write_bytes(payload)
            _, rows = load_bundle(root, hashlib.sha256(payload).hexdigest())
            self.assertEqual(set(rows), {'min_k'})
            bundle['files']['1d-raw.csv'] = {'bytes': 0, 'sha256': ''}
            payload = json.dumps(bundle).encode()
            (root / 'bundle.json').write_bytes(payload)
            with self.assertRaisesRegex(ValueError, 'inventory'):
                load_bundle(root, hashlib.sha256(payload).hexdigest())

    def fixture(self, root, corrupt_candidate=False):
        source = {'status': 'SAMPLE_COLLECTED_NOT_ACCEPTED', 'code': '600000.SH', 'day': '20200708'}
        source_bytes = json.dumps(source).encode()
        report = {'status': 'PROVISIONAL_CANDIDATES_NOT_IMPORT_APPROVED',
                  'source_manifest_sha256': hashlib.sha256(source_bytes).hexdigest()}
        data = {'source-manifest.json': source_bytes, 'candidate-report.json': json.dumps(report).encode()}
        for period, table in TABLES.items():
            stamp, epoch = {'1d': ('20200708', '1594137600000'),
                            '1m': ('20200708093000', '1594171800000'),
                            '5m': ('20200708093500', '1594172100000')}[period]
            row = dict(source_index=stamp, time=epoch, open='12.17', high='12.44',
                       low='12.03', close='12.14', volume='100', amount='121700')
            stream = io.StringIO()
            writer = csv.DictWriter(stream, fieldnames=list(row))
            writer.writeheader()
            writer.writerow(row)
            data[period + '-raw.csv'] = stream.getvalue().encode()
            candidate, _ = convert(row, '600000.SH', period, '20200708')
            if corrupt_candidate:
                candidate['volume'] += 1
            data[table + '-candidate.jsonl'] = (json.dumps(candidate) + '\n').encode()
        bundle = {'schema': 'hikyuu-terminal-sample-v1', 'code': '600000.SH', 'day': '20200708',
                  'files': {name: {'bytes': len(value), 'sha256': hashlib.sha256(value).hexdigest()}
                            for name, value in data.items()}}
        for name, value in data.items():
            (root / name).write_bytes(value)
        payload = json.dumps(bundle).encode()
        (root / 'bundle.json').write_bytes(payload)
        return hashlib.sha256(payload).hexdigest()

    def test_recomputes_source_before_database_access(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            digest = self.fixture(root)
            _, rows = load_bundle(root, digest)
            self.assertEqual(set(rows), {'day_k', 'min_k', 'min5_k'})
            self.assertEqual(rows['day_k'][0]['date'], 1594137600)

    def test_hash_valid_but_bad_conversion_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            digest = self.fixture(root, corrupt_candidate=True)
            with self.assertRaisesRegex(ValueError, 'does not equal source conversion'):
                load_bundle(root, digest)

    def test_transfer_hash_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.fixture(root)
            with self.assertRaisesRegex(ValueError, 'manifest hash mismatch'):
                load_bundle(root, '0' * 64)


if __name__ == '__main__':
    unittest.main()
