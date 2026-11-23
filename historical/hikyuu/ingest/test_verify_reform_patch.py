import copy
import csv
from datetime import datetime, timezone, timedelta
import io
import json
from pathlib import Path
import tempfile
import unittest
from historical.hikyuu.ingest.verify_reform_patch import patch_weights, compare_event, load_reform
from historical.hikyuu.ingest.upload_terminal_sample import adjustment_files, sha


class ReformTests(unittest.TestCase):
    def weight(self):
        return dict(market='SZ', code='000523', date=20051230, suogu=.5799999833106995,
                    countAsGift=0, countForSell=0, priceForSell=0, bonus=0,
                    countOfIncreasement=0, totalCount=17258.1796875, freeCount=9418.669921875)

    def test_patch_preserves_other_rows_and_fields(self):
        target = self.weight()
        other = dict(target, date=20060101, bonus=123)
        original = [target, other]
        before = copy.deepcopy(original)
        result, change = patch_weights(original, '000523.SZ', '20051230')
        self.assertEqual(original, before)
        self.assertEqual(result[0], dict(target, suogu=0))
        self.assertEqual(result[1], other)
        self.assertEqual(change['changed_fields'], ['suogu'])

    def test_ambiguous_or_changed_target_rejected(self):
        row = self.weight()
        for rows in ([], [row, row], [dict(row, suogu=.9)], [dict(row, bonus=100)]):
            with self.assertRaises(ValueError):
                patch_weights(rows, '000523.SZ', '20051230')

    def fixture(self, multiplier):
        frames = {'wide-none': [], 'wide-back': [], 'wide-back_ratio': []}
        client = []
        for day in ('20051117', '20051118', '20051230', '20060104'):
            prices = dict(open=3., high=3.1, low=2.9, close=3.)
            frames['wide-none'].append(dict(source_index=day, **prices))
            for mode in ('back', 'back_ratio'):
                # Terminal prior historical baseline differs, but no event adjustment.
                frames['wide-' + mode].append(dict(source_index=day, **{
                    k: v * 2 + (1 if mode == 'back' else 0) for k, v in prices.items()}))
                values = {k: v * (multiplier if day >= '20051230' else 1) for k, v in prices.items()}
                client.append(dict(mode=mode, datetime=day[:4] + '-' + day[4:6] + '-' + day[6:] + ' 00:00:00', **values))
        return frames, client

    def test_actual_event_error_disappears_after_patch(self):
        frames, bad = self.fixture(.58)
        before = compare_event(frames, bad, '20051230')
        _, good = self.fixture(1)
        after = compare_event(frames, good, '20051230')
        for mode in ('back', 'back_ratio'):
            self.assertGreater(before[mode]['max_post_event_normalized_difference'], 1)
            self.assertLess(after[mode]['max_post_event_normalized_difference'], 1e-12)

    def test_loader_binds_symbol_hash_and_conversion(self):
        frames, _ = self.fixture(1)
        for mode in ('none', 'back', 'back_ratio'):
            for row in frames['wide-' + mode]:
                row.update(time=int(datetime.strptime(row['source_index'], '%Y%m%d').replace(
                    tzinfo=timezone(timedelta(hours=8))).timestamp()) * 1000, volume=100, amount=30000)
            frames['short-' + mode] = frames['wide-' + mode]
        frames['dividends-before'] = frames['dividends-after'] = [{'source_index': '20050401', 'interest': '.1'}]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report = dict(symbol='000523.SZ', event_date='20051230',
                          status='ADJUSTMENT_EVIDENCE_CAPTURED_NOT_ACCEPTED', dividend_snapshot_stable=True, files=[])
            for name, rows in frames.items():
                stream = io.StringIO()
                writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
                writer.writeheader()
                writer.writerows(rows)
                data = stream.getvalue().encode()
                (root / (name + '.csv')).write_bytes(data)
                report['files'].append(dict(file=name + '.csv', sha256=sha(data)))
            payload = json.dumps(report).encode()
            path = root / 'adjustment-manifest.json'
            path.write_bytes(payload)
            bundle = adjustment_files(path, payload, report)['bundle.json']
            (root / 'bundle.json').write_bytes(bundle)
            meta, expected, _ = load_reform(root, sha(bundle), 'langqi')
            self.assertEqual(meta['code'], '000523.SZ')
            self.assertEqual(expected['day_k'][0]['market'], 'SZ')
            with self.assertRaisesRegex(ValueError, 'identity'):
                load_reform(root, sha(bundle), 'guanggang')
            (root / 'wide-none.csv').write_bytes(b'corrupted')
            with self.assertRaisesRegex(ValueError, 'hash mismatch'):
                load_reform(root, sha(bundle), 'langqi')


if __name__ == '__main__':
    unittest.main()
