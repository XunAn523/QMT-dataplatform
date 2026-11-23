from datetime import datetime, timedelta, timezone
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

import pandas as pd

from historical.hikyuu.ingest.collect_daily_market_candidate import collect_candidate
from historical.hikyuu.ingest.probe_daily_market_classes import SYMBOLS, build_bundle
from historical.hikyuu.ingest.rehearse_daily_market_classes import load_bundle
from historical.hikyuu.ingest.rehearse_daily_periods import prepare_candidates


class ClassRehearsalTests(unittest.TestCase):
    def bundle(self):
        api = Mock()
        labels = {'1w':'20261108','1mon':'20261130','1q':'20261231','1hy':'20261231','1y':'20261231'}
        zone = timezone(timedelta(hours=8))
        def get(fields, codes, **kwargs):
            period = kwargs['period']
            stamp = labels.get(period, '20261103' if period == '1d' else '20261103150000')
            fmt = '%Y%m%d' if len(stamp) == 8 else '%Y%m%d%H%M%S'
            ms = int(datetime.strptime(stamp, fmt).replace(tzinfo=zone).timestamp()*1000)
            frame = pd.DataFrame([dict(time=ms,open=12.17,high=12.44,low=12.03,close=12.14,
                                       volume=123456,amount=121700)], index=[stamp])
            return {codes[0]:frame}
        api.get_market_data_ex.side_effect = get
        return build_bundle([collect_candidate(api, code, '2026-11-03', datetime(2026,11,3,16,tzinfo=zone))
                             for code in SYMBOLS])

    def test_all_classes_convert_without_index_volume_division(self):
        files = self.bundle()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            folder = Path(tmp)
            for name, content in files.items(): (folder/name).write_bytes(content)
            data = load_bundle(folder, hashlib.sha256(files['bundle.json']).hexdigest())
            for code in SYMBOLS:
                converted, evidence = prepare_candidates(*data[code], code)
                self.assertEqual(len(converted), 12)
                self.assertTrue(all(rows[0]['volume'] == 123456000 for rows in converted.values()))
                self.assertTrue(all(row['status'] == 'ENCODED_FOR_ISOLATED_TEST' for row in evidence.values()))
                self.assertTrue(all(rows[0]['code'] == code[:6] and rows[0]['market'] == code[-2:]
                                    for rows in converted.values()))
            (folder/'000001_SH__1m-raw.csv').write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError, 'mismatch'):
                load_bundle(folder, hashlib.sha256(files['bundle.json']).hexdigest())


if __name__ == '__main__':
    unittest.main()
