from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from historical.hikyuu.ingest.recent_market_source_index import inspect
from historical.hikyuu.ingest.test_recent_market_process import fixture


class RecentSourceIndexTests(unittest.TestCase):
    def test_late_daily_evidence_is_retained_without_claiming_completeness(self):
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            source = Path(tmp)
            result = inspect(source, fixture(source))
            self.assertEqual(result['status'], 'DAILY_SOURCE_CAPTURED')
            self.assertEqual(result['encoded_day']['volume'], 100000)
            self.assertFalse(result['source_completeness_verified'])

    def test_failed_download_is_reviewed_even_if_cache_has_a_row(self):
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            source = Path(tmp)
            result = inspect(source, fixture(source, download_fail=True))
            self.assertEqual(result['status'], 'SOURCE_REQUIRES_REVIEW')
            self.assertIsNone(result['encoded_day'])


if __name__ == '__main__':
    unittest.main()
