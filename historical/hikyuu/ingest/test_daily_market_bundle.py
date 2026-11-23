from datetime import datetime, timedelta, timezone
import csv
import hashlib
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

import pandas as pd

from historical.hikyuu.ingest.collect_daily_market_candidate import collect_candidate
from historical.hikyuu.ingest.daily_market_bundle import bundle_files, encode_candidates, load_bundle, sha


class DailyMarketBundleTests(unittest.TestCase):
    def capture(self, captured=None):
        zone = timezone(timedelta(hours=8))
        at = captured or datetime(2026,11,4,16,tzinfo=zone)
        labels = {'1w':'20261108','1mon':'20261130','1q':'20261231','1hy':'20261231','1y':'20261231'}
        api = Mock()
        def get(fields, codes, **kwargs):
            period=kwargs['period']
            label=labels.get(period,'20261104' if period=='1d' else '20261104150000')
            fmt='%Y%m%d' if len(label)==8 else '%Y%m%d%H%M%S'
            ms=int(datetime.strptime(label,fmt).replace(tzinfo=zone).timestamp()*1000)
            return {codes[0]:pd.DataFrame([dict(time=ms,open=12.17,high=12.44,low=12.03,close=12.14,
                                                volume=123456,amount=121700)],index=[label])}
        api.get_market_data_ex.side_effect=get
        return collect_candidate(api,'000001.SH','2026-11-04',at)

    def change_row(self,report,raw,period,**values):
        item=next(p for p in report['periods'] if p['period']==period)
        reader=csv.DictReader(io.StringIO(raw[item['file']].decode('utf-8')))
        rows=list(reader)
        rows[0].update(values)
        out=io.StringIO(newline='')
        writer=csv.DictWriter(out,fieldnames=reader.fieldnames,lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)
        raw[item['file']]=out.getvalue().encode('utf-8')
        item['sha256']=hashlib.sha256(raw[item['file']]).hexdigest()

    def test_roundtrip_preserves_index_volume_and_all_periods(self):
        report, raw = self.capture()
        files = bundle_files(report,raw)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            folder=Path(tmp)
            for name,data in files.items(): (folder/name).write_bytes(data)
            recovered, recovered_raw = load_bundle(folder,sha(files['bundle.json']))
            candidates, summary = encode_candidates(recovered,recovered_raw)
            self.assertEqual(len(candidates),12)
            self.assertTrue(all(rows[0]['volume']==123456000 for rows in candidates.values()))
            self.assertTrue(all(item['status']=='ENCODED_NOT_APPROVED' for item in summary.values()))
            self.assertFalse(recovered['database_written'])
            (folder/'1m-raw.csv').write_bytes(b'altered')
            with self.assertRaisesRegex(ValueError,'mismatch'):
                load_bundle(folder,sha(files['bundle.json']))

    def test_late_capture_never_invents_past_long_periods(self):
        report,raw = self.capture(datetime(2026,11,5,16,tzinfo=timezone(timedelta(hours=8))))
        bundle_files(report,raw)
        candidates,summary = encode_candidates(report,raw)
        self.assertEqual(len(candidates),7)
        self.assertEqual(summary['week_k']['source_status'],'RETROSPECTIVE_ASOF_UNAVAILABLE')

    def test_period_failure_is_local_and_never_assumed_suspension(self):
        report,raw=self.capture()
        item=next(x for x in report['periods'] if x['period']=='1w')
        raw.pop(item['file'])
        item.clear()
        item.update(period='1w',status='NO_FRAME_UNRESOLVED',rows=0)
        bundle_files(report,raw)
        candidates,summary=encode_candidates(report,raw)
        self.assertEqual(len(candidates),11)
        self.assertEqual(summary['week_k']['status'],'SOURCE_REVIEW_REQUIRED')
        self.assertEqual(summary['week_k']['source_status'],'NO_FRAME_UNRESOLVED')

    def test_mismatched_raw_hash_is_rejected(self):
        report,raw=self.capture()
        raw['1m-raw.csv']=b'bad'
        with self.assertRaisesRegex(ValueError,'digest'):
            bundle_files(report,raw)

    def test_inconsistent_ohlc_is_preserved_and_recorded(self):
        report,raw=self.capture()
        self.change_row(report,raw,'15m',high='12.44',close='12.46')
        candidates,summary=encode_candidates(report,raw)
        self.assertEqual(candidates['min15_k'][0]['high'],12440)
        self.assertEqual(candidates['min15_k'][0]['close'],12460)
        self.assertEqual(summary['min15_k']['source_ohlc_anomaly_rows'],1)
        self.assertEqual(summary['min15_k']['source_ohlc_anomaly_examples'][0]['close'],'12.46')

    def test_near_integer_float_amount_is_snapped_only_within_two_ulp(self):
        report,raw=self.capture()
        self.change_row(report,raw,'2h',amount='121699.99999999999')
        candidates,summary=encode_candidates(report,raw)
        self.assertEqual(candidates['hour2_k'][0]['amount'],121700)
        self.assertEqual(summary['hour2_k']['other_loss_rows'],0)
        self.assertEqual(summary['hour2_k']['encoding_loss_rows'],1)
        self.change_row(report,raw,'2h',amount='121699.2')
        candidates,summary=encode_candidates(report,raw)
        self.assertEqual(candidates['hour2_k'][0]['amount'],121699)
        self.assertEqual(summary['hour2_k']['other_loss_rows'],1)

    def test_negative_volume_remains_unrepresentable(self):
        report,raw=self.capture()
        self.change_row(report,raw,'1d',volume='-979914659')
        candidates,summary=encode_candidates(report,raw)
        self.assertNotIn('day_k',candidates)
        self.assertEqual(summary['day_k']['error'],'Invalid numeric value')


if __name__ == '__main__':
    unittest.main()
