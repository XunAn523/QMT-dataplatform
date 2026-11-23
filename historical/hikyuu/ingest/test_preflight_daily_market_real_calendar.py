from pathlib import Path
import tempfile
import unittest

from historical.hikyuu.ingest.daily_market_bundle import encode_candidates, load_bundle, sha
from historical.hikyuu.ingest.preflight_daily_market_real_calendar import extract
from historical.hikyuu.ingest.rehearse_daily_market_classes import SYMBOLS
from historical.hikyuu.ingest.test_rehearse_daily_market_classes import ClassRehearsalTests


class RealCalendarPreflightTests(unittest.TestCase):
    def test_extract_keeps_source_values_and_detects_changed_class_file(self):
        files=ClassRehearsalTests().bundle()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp)
            source=root/'source'
            source.mkdir()
            for name,data in files.items(): (source/name).write_bytes(data)
            output=root/'output'
            output.mkdir()
            extracted=extract(source,sha(files['bundle.json']),output)
            self.assertEqual(set(extracted),set(SYMBOLS))
            for code,(folder,digest) in extracted.items():
                report,raw=load_bundle(folder,digest)
                encoded,_=encode_candidates(report,raw)
                self.assertEqual(report['code'],code)
                self.assertEqual(encoded['min_k'][0]['volume'],123456000)
            (source/'000001_SH__1m-raw.csv').write_bytes(b'tampered')
            with self.assertRaisesRegex(ValueError,'mismatch'):
                extract(source,sha(files['bundle.json']),root/'unused')


if __name__=='__main__':unittest.main()
