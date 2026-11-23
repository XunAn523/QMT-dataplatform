import copy
import csv
from datetime import datetime, timezone, timedelta
import io
import json
from pathlib import Path
import tempfile
import unittest

from historical.hikyuu.ingest.terminal_adjustment_check import compare_adjustments, compare_history, load_adjustment, WORKER
from historical.hikyuu.ingest.upload_terminal_sample import adjustment_files, sha


class AdjustmentComparisonTests(unittest.TestCase):
    def fixture(self):
        raw = [dict(source_index=day, open=o, high=h, low=l, close=c)
               for day, o, h, l, c in [
                   ('20200722', 11.55, 11.75, 11.5, 11.62),
                   ('20200723', 10.99, 10.99, 10.61, 10.84),
                   ('20200724', 10.78, 10.8, 10.4, 10.42)]]
        frames = {'wide-none': raw, 'dividends-before': [
            {'source_index': '20200723', 'interest': '0.6', 'dr': '1.054446'}]}
        client = []
        for mode in ('back', 'back_ratio'):
            frames['wide-' + mode] = []
            for row in raw:
                local = {k: (v if row['source_index'] < '20200723' else
                             v + .6 if mode == 'back' else v * (11.62 / 11.02))
                         for k, v in row.items() if k != 'source_index'}
                frames['wide-' + mode].append(dict(source_index=row['source_index'],
                    **{k: v * 8 + (20 if mode == 'back' else 0) for k, v in local.items()}))
                day = row['source_index']
                client.append(dict(mode=mode, datetime=day[:4] + '-' + day[4:6] + '-' + day[6:], **local))
        weights = [dict(date=20200723, bonus=6000, countAsGift=0, countForSell=0,
                        countOfIncreasement=0, suogu=0)]
        return frames, client, weights

    def test_different_baselines_preserve_local_event(self):
        result = compare_adjustments(*self.fixture())
        for detail in result['modes'].values():
            self.assertGreater(detail['max_absolute_terminal_native_difference'], 50)
            for source in ('terminal', 'hikyuu'):
                self.assertLess(detail[source]['max_normalized_price_error'], 1e-12)

    def test_wrong_adjustment_is_visible(self):
        frames, client, weights = self.fixture()
        client[1]['close'] += .5
        result = compare_adjustments(frames, client, weights)
        self.assertAlmostEqual(result['modes']['back']['hikyuu']['max_normalized_price_error'], .5)

    def test_history_reports_first_and_worst_absolute_differences(self):
        frames, client, _ = self.fixture()
        result = compare_history(frames, client)
        self.assertEqual(result['back']['rows'], 3)
        self.assertEqual(result['back']['over_1cent']['first']['date'], '20200722')
        self.assertGreater(result['back']['worst']['abs_error'], 50)
        with self.assertRaisesRegex(ValueError, 'date keys mismatch'):
            compare_history(frames, client + [client[0]])

    def test_mismatched_event_and_missing_keys_rejected(self):
        frames, client, weights = self.fixture()
        bad_weights = copy.deepcopy(weights)
        bad_weights[0]['bonus'] = 600
        with self.assertRaisesRegex(ValueError, 'cash event mismatch'):
            compare_adjustments(frames, client, bad_weights)
        with self.assertRaisesRegex(ValueError, 'date keys mismatch'):
            compare_adjustments(frames, client[:-1], weights)

    def test_worker_compiles_without_importing_hikyuu(self):
        compile(WORKER, '<hikyuu-worker>', 'exec')

    def test_bundle_reconversion_and_tamper_rejection(self):
        frames, _, _ = self.fixture()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report = {'status': 'ADJUSTMENT_EVIDENCE_CAPTURED_NOT_ACCEPTED',
                      'symbol': '600000.SH', 'event_date': '20200723',
                      'dividend_snapshot_stable': True, 'files': []}
            for mode in ('none', 'back', 'back_ratio'):
                for window in ('wide', 'short'):
                    frames[window + '-' + mode] = copy.deepcopy(frames['wide-' + mode])
                    for row in frames[window + '-' + mode]:
                        row['time'] = int(datetime.strptime(row['source_index'], '%Y%m%d').replace(
                            tzinfo=timezone(timedelta(hours=8))).timestamp()) * 1000
                        row.update(volume=100, amount=110000)
            frames['dividends-after'] = frames['dividends-before']
            for name, rows in frames.items():
                stream = io.StringIO()
                writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
                writer.writeheader()
                writer.writerows(rows)
                data = stream.getvalue().encode()
                (root / (name + '.csv')).write_bytes(data)
                report['files'].append({'file': name + '.csv', 'sha256': sha(data)})
            manifest = json.dumps(report).encode()
            path = root / 'adjustment-manifest.json'
            path.write_bytes(manifest)
            bundle = adjustment_files(path, manifest, report)['bundle.json']
            (root / 'bundle.json').write_bytes(bundle)
            _, expected, _ = load_adjustment(root, sha(bundle))
            self.assertEqual(len(expected['day_k']), 3)
            self.assertEqual(expected['day_k'][0]['close'], 11620)
            report['full_history_requested'] = True
            for mode in ('none', 'back', 'back_ratio'):
                name = 'wide-' + mode + '.csv'
                rows = list(csv.DictReader(io.StringIO((root / name).read_text())))
                anchor = dict(rows[0], source_index='19991110', time='942163200000')
                stream = io.StringIO()
                writer = csv.DictWriter(stream, fieldnames=list(anchor))
                writer.writeheader()
                writer.writerows([anchor] + rows)
                data = stream.getvalue().encode()
                (root / name).write_bytes(data)
                for item in report['files']:
                    if item['file'] == name:
                        item['sha256'] = sha(data)
            manifest = json.dumps(report).encode()
            path.write_bytes(manifest)
            bundle = adjustment_files(path, manifest, report)['bundle.json']
            (root / 'bundle.json').write_bytes(bundle)
            metadata, expected, _ = load_adjustment(root, sha(bundle))
            self.assertTrue(metadata['full_history'])
            self.assertEqual(len(expected['day_k']), 4)
            (root / 'wide-none.csv').write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError, 'hash mismatch'):
                load_adjustment(root, sha(bundle))


if __name__ == '__main__':
    unittest.main()
