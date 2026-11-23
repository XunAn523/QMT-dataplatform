import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from historical.hikyuu.ingest.collect_terminal_minute_chunk import process
from historical.hikyuu.ingest.publish_recent_holdings import validate_plan
from historical.hikyuu.ingest.recent_holdings_contract import FIRST, LAST, SYMBOLS
from historical.hikyuu.ingest.terminal_minute_chunk import convert_chunk
from historical.hikyuu.ingest.terminal_minute_chunk_bundle import bundle_files, load_chunk


class RecentHoldingsTests(unittest.TestCase):
    def test_recent_bundle_is_scoped_and_preserves_original_volume(self):
        api, frame = Mock(), Mock()
        frame.columns = ['time', 'open', 'high', 'low', 'close', 'volume', 'amount']
        frame.to_csv.return_value = ('source_index,time,open,high,low,close,volume,amount\n'
                                     '20261103093000,1793669400000,12.17,12.44,12.03,12.14,123,121700\n')
        api.get_local_data.return_value = {'000333.SZ': frame}
        from datetime import datetime, timedelta, timezone
        epoch = int(datetime(2026, 11, 3, 9, 30, tzinfo=timezone(timedelta(hours=8))).timestamp()*1000)
        frame.to_csv.return_value = frame.to_csv.return_value.replace('1793669400000', str(epoch))
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            report = process(api, '000333.SZ', FIRST, LAST, root, holdings_recent=True)
            (root/'manifest.json').write_text(json.dumps(report))
            files = bundle_files(root/'manifest.json')
            received = root/'received'
            received.mkdir()
            for name, value in files.items():
                (received/name).write_bytes(value)
            bundle, _, rows = load_chunk(received, hashlib.sha256(files['bundle.json']).hexdigest())
            self.assertEqual(bundle['schema'], 'hikyuu-terminal-minute-holdings-recent-v1')
            self.assertEqual(rows[0]['volume'], 123000)
            self.assertEqual(api.get_local_data.call_args.kwargs['dividend_type'], 'none')
            self.assertFalse(api.get_local_data.call_args.kwargs['fill_data'])

    def test_scope_cannot_expand_or_enable_recent_by_default(self):
        for code, start, end, recent in [('000333.SZ', FIRST, LAST, False),
                                         ('000001.SH', FIRST, LAST, True),
                                         ('000333.SZ', FIRST, '20261104', True)]:
            with self.assertRaises(ValueError):
                convert_chunk(code, start, end, [], holdings_recent=recent)

    def test_plan_requires_all_holdings_and_source_volume(self):
        plan = dict(schema='holdings-recent-20261103-v1', first=FIRST, last=LAST, period='1m',
                    adjustment='none', fill_data=False, volume_policy='SOURCE_UNCHANGED',
                    entries=[dict(code=c, status='DELIVERED', rows=1, sha256='a'*64) for c in sorted(SYMBOLS)])
        raw = json.dumps(plan).encode()
        self.assertEqual(len(validate_plan(raw, hashlib.sha256(raw).hexdigest())), 26)
        plan['volume_policy'] = 'DIVIDE_BY_100'
        raw = json.dumps(plan).encode()
        with self.assertRaises(ValueError):
            validate_plan(raw, hashlib.sha256(raw).hexdigest())


if __name__ == '__main__':
    unittest.main()
