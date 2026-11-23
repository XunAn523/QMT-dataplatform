import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

import pandas as pd

from historical.hikyuu.ingest.inspect_daily_period_evidence import alias_comparison, load_evidence, query_open_end
from historical.hikyuu.ingest.probe_terminal_daily_periods import CODE, PERIODS, capture_period


class InspectEvidenceTests(unittest.TestCase):
    def fixture(self, root):
        frame = pd.DataFrame([dict(time=1, open=1, high=1, low=1, close=1, volume=10, amount=20)], index=['20261103'])
        api = Mock()
        api.get_market_data_ex.return_value = {CODE: frame}
        entries = [capture_period(api, CODE, period, root) for period in PERIODS]
        manifest = dict(status='PERIOD_PROBE_CAPTURED_NOT_ACCEPTED', code=CODE, adjustment='none', fill_data=False,
                        database_written=False, cache_deleted=False, periods=entries)
        path = root/'manifest.json'
        path.write_text(json.dumps(manifest))
        return path, api

    def test_checks_hashes_and_compares_aliases(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            path, api = self.fixture(root)
            entries = load_evidence(path)
            result = alias_comparison(entries, '2h', '120m')
            self.assertTrue(all(v['raw_equal'] for v in result['views']))
            (root/'2h-20261103.csv').write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError, 'changed'):
                load_evidence(path)

    def test_open_end_query_does_not_request_download_or_fill(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            path, api = self.fixture(Path(tmp))
            entries = load_evidence(path)
            api.reset_mock()
            result = query_open_end(api, entries, '1y')
            self.assertEqual(result['status'], 'DATA')
            self.assertTrue(result['last_index_same_as_bounded'])
            api.download_history_data.assert_not_called()
            self.assertEqual(api.get_market_data_ex.call_args.kwargs['end_time'], '')
            self.assertFalse(api.get_market_data_ex.call_args.kwargs['fill_data'])


if __name__ == '__main__':
    unittest.main()
