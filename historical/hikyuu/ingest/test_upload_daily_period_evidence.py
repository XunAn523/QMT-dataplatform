import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

import pandas as pd

from historical.hikyuu.ingest.probe_terminal_daily_periods import CODE, PERIODS, capture_period
from historical.hikyuu.ingest.upload_daily_period_evidence import LONG, evidence_files


class PeriodEvidenceUploadTests(unittest.TestCase):
    def fixture(self, root):
        probe = root/'probe'
        inspect = root/'inspect'
        probe.mkdir()
        inspect.mkdir()
        frame = pd.DataFrame([dict(time=1, open=1, high=1, low=1, close=1, volume=10, amount=20)], index=['20261103'])
        api = Mock()
        api.get_market_data_ex.return_value = {CODE: frame}
        entries = [capture_period(api, CODE, period, probe) for period in PERIODS]
        source = probe/'manifest.json'
        source.write_text(json.dumps(dict(status='PERIOD_PROBE_CAPTURED_NOT_ACCEPTED', code=CODE,
            adjustment='none', fill_data=False, database_written=False, cache_deleted=False, periods=entries)))
        result = inspect/'report.json'
        result.write_text(json.dumps(dict(status='PERIOD_EVIDENCE_INSPECTED_NOT_ACCEPTED', code=CODE,
            production_writes=False, history_download_requested=False, cache_deleted=False,
            source_manifest=str(source.resolve()), open_end=[dict(period=p) for p in LONG])))
        return source, result

    def test_bundle_contains_untouched_hash_bound_evidence(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            source, result = self.fixture(Path(tmp))
            files = evidence_files(source, result)
            bundle = json.loads(files['bundle.json'])
            self.assertEqual(bundle['schema'], 'terminal-daily-period-evidence-v1')
            self.assertFalse(bundle['database_written'])
            self.assertEqual(len(files), 31)
            self.assertEqual(bundle['files']['1m-20261103.csv']['sha256'],
                             hashlib.sha256(files['1m-20261103.csv']).hexdigest())

    def test_changed_source_file_or_unrelated_report_refused(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            source, result = self.fixture(Path(tmp))
            (source.parent/'1m-20261103.csv').write_text('changed')
            with self.assertRaisesRegex(ValueError, 'changed'):
                evidence_files(source, result)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            source, result = self.fixture(Path(tmp))
            report = json.loads(result.read_text())
            report['source_manifest'] = str(source.parent/'other.json')
            result.write_text(json.dumps(report))
            with self.assertRaisesRegex(ValueError, 'linkage'):
                evidence_files(source, result)


if __name__ == '__main__':
    unittest.main()
