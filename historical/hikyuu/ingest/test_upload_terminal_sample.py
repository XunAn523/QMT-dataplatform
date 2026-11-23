import json
from pathlib import Path
import tempfile
import unittest
from historical.hikyuu.ingest.upload_terminal_sample import sample_files, sha


class BundleTests(unittest.TestCase):
    def test_one_minute_bundle_contains_only_minute_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = self.fixture(root)
            source_path = root / 'manifest.json'
            source = json.loads(source_path.read_text())
            source['periods'] = [item for item in source['periods'] if item['period'] == '1m']
            data = json.dumps(source).encode()
            source_path.write_bytes(data)
            report = json.loads(path.read_text())
            report['periods'] = [item for item in report['periods'] if item['period'] == '1m']
            report['source_manifest_sha256'] = sha(data)
            path.write_text(json.dumps(report))
            files = sample_files(path)
            self.assertEqual(set(files), {'bundle.json', 'source-manifest.json',
                'candidate-report.json', '1m-raw.csv', 'min_k-candidate.jsonl'})
            self.assertEqual(json.loads(files['bundle.json'])['schema'], 'hikyuu-terminal-minute-sample-v1')

    def fixture(self, root):
        candidate = root / 'candidate_test'
        candidate.mkdir()
        source = {'status': 'SAMPLE_COLLECTED_NOT_ACCEPTED', 'code': '600000.SH',
                  'day': '20200708', 'periods': []}
        report = {'status': 'PROVISIONAL_CANDIDATES_NOT_IMPORT_APPROVED', 'periods': []}
        for period, table in [('1d', 'day_k'), ('1m', 'min_k'), ('5m', 'min5_k')]:
            raw, encoded = b'raw sample', b'candidate sample'
            raw_name, name = period + '-raw.csv', table + '-candidate.jsonl'
            (root / raw_name).write_bytes(raw)
            (candidate / name).write_bytes(encoded)
            source['periods'].append({'period': period, 'file': raw_name, 'sha256': sha(raw)})
            report['periods'].append({'period': period, 'candidate': name, 'sha256': sha(encoded)})
        data = json.dumps(source).encode()
        (root / 'manifest.json').write_bytes(data)
        report['source_manifest_sha256'] = sha(data)
        path = candidate / 'report.json'
        path.write_text(json.dumps(report))
        return path

    def test_only_manifest_bound_files_are_bundled(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report = self.fixture(root)
            (root / 'credentials.txt').write_text('not for transfer')
            files = sample_files(report)
            self.assertEqual(len(files), 9)
            self.assertNotIn('credentials.txt', files)
            bundle = json.loads(files['bundle.json'])
            self.assertEqual(len(bundle['files']), 8)

    def test_changed_source_blocks_upload(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report = self.fixture(root)
            (root / '1m-raw.csv').write_text('changed')
            with self.assertRaisesRegex(ValueError, 'hash mismatch'):
                sample_files(report)

    def test_adjustment_bundle_and_tamper_rejection(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            names = [w + '-' + m + '.csv' for w in ('wide', 'short')
                     for m in ('none', 'back', 'back_ratio')]
            names += ['dividends-before.csv', 'dividends-after.csv']
            report = {'status': 'ADJUSTMENT_EVIDENCE_CAPTURED_NOT_ACCEPTED',
                      'symbol': '600000.SH', 'event_date': '20200723',
                      'dividend_snapshot_stable': True, 'files': []}
            for name in names:
                (root / name).write_bytes(b'evidence')
                report['files'].append({'file': name, 'sha256': sha(b'evidence')})
            path = root / 'manifest.json'
            path.write_text(json.dumps(report))
            (root / 'credentials.txt').write_text('private')
            files = sample_files(path)
            self.assertEqual(len(files), 10)
            self.assertNotIn('credentials.txt', files)
            self.assertEqual(json.loads(files['bundle.json'])['schema'],
                             'hikyuu-terminal-adjustment-v1')
            (root / names[0]).write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError, 'hash mismatch'):
                sample_files(path)
            report['files'][0]['file'] = '../outside.csv'
            path.write_text(json.dumps(report))
            with self.assertRaisesRegex(ValueError, 'inventory'):
                sample_files(path)


if __name__ == '__main__':
    unittest.main()
