import csv
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from historical.hikyuu.ingest.prepare_terminal_sample import convert
from historical.hikyuu.ingest.prepare_terminal_sample import main


class ConversionTests(unittest.TestCase):
    def test_one_minute_prepares_without_daily_or_five_minute(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            row = self.row()
            row.update(source_index='20200708093000', time='1594171800000')
            raw = root / '1m-raw.csv'
            with raw.open('w', newline='', encoding='utf-8') as stream:
                writer = csv.DictWriter(stream, fieldnames=list(row))
                writer.writeheader()
                writer.writerow(row)
            manifest = dict(status='SAMPLE_COLLECTED_NOT_ACCEPTED', code='600000.SH', day='20200708',
                periods=[dict(period='1m', file=raw.name, rows=1,
                              sha256=hashlib.sha256(raw.read_bytes()).hexdigest())])
            path = root / 'manifest.json'
            path.write_text(json.dumps(manifest))
            with patch.object(sys, 'argv', ['prepare_terminal_sample', '--manifest', str(path)]):
                main()
            output = list(root.glob('candidate_*/report.json'))
            self.assertEqual(len(output), 1)
            report = json.loads(output[0].read_text())
            self.assertEqual([p['period'] for p in report['periods']], ['1m'])
            self.assertIsNone(report['periods'][0]['daily_delta'])
            self.assertTrue((output[0].parent / 'min_k-candidate.jsonl').is_file())

    def row(self):
        return dict(source_index="20200708", time="1594137600000", open="12.17",
                    high="12.44", low="12.03", close="12.14", volume="1048792", amount="1282340000.75")

    def test_2020_date_preserved_and_legacy_encoding(self):
        candidate, losses = convert(self.row(), "600000.SH", "1d", "20200708")
        self.assertEqual(candidate["date"], 1594137600)
        self.assertEqual(candidate["open"], 12170)
        self.assertEqual(candidate["volume"], 1048792000)
        self.assertEqual(candidate["amount"], 1282340000)
        self.assertEqual(losses["amount"], "0.75")

    def test_timezone_shift_rejected(self):
        row = self.row()
        row["time"] = str(int(row["time"]) + 28800000)
        with self.assertRaisesRegex(ValueError, "Index/time mismatch"):
            convert(row, "600000.SH", "1d", "20200708")

    def test_zero_volume_minute_preserved(self):
        row = self.row()
        row.update(source_index="20200708145900", time="1594191540000", volume="0", amount="0")
        candidate, _ = convert(row, "600000.SH", "1m", "20200708")
        self.assertEqual(candidate["volume"], 0)
        self.assertEqual(candidate["date"], 1594191540)

    def test_default_converter_still_rejects_inconsistent_ohlc(self):
        row=self.row()
        row['close']='12.45'
        with self.assertRaisesRegex(ValueError,'Invalid OHLC'):
            convert(row,'600000.SH','1d','20200708')


if __name__ == "__main__":
    unittest.main()
