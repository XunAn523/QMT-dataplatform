import io
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

from probe_hikyuu_detail_market_day import Reader, capture, day_rows, shape, summarize


class API:
    def get_security_bars(self,*args):
        return [dict(year=2026,month=10,day=23,vol=0)]

    def get_index_bars(self,*args):
        return self.get_security_bars()

    def get_history_minute_time_data(self,*args):
        return [dict(price=1,vol=0)]*240

    def get_history_transaction_data(self,market,code,offset,count,day):
        return [dict(time='15:00',price=1,vol=0)] if offset==0 else []

    def disconnect(self):
        pass


class MarketDayTests(unittest.TestCase):
    def test_raw_zero_and_missing_are_distinct(self):
        self.assertTrue(shape([dict(price=1,vol=0)])['all_zero_volume'])
        self.assertFalse(shape([dict(price=1)])['all_zero_volume'])
        self.assertFalse(shape([])['all_zero_volume'])

    def test_duplicate_transactions_are_counted_not_removed(self):
        result=shape([dict(time='10:00',vol=2)]*2)
        self.assertEqual(result['rows'],2)
        self.assertEqual(result['repeated_time_rows'],1)

    def test_empty_confirmation_requires_sentinel(self):
        reader=Reader(API,io.StringIO())
        with patch.object(reader,'request',side_effect=[[],[],[]]):
            with self.assertRaisesRegex(ConnectionError,'sentinel'):
                reader.detail('get_history_minute_time_data',1,'501023',20261023)

    def test_changed_empty_not_accepted(self):
        reader=Reader(API,io.StringIO())
        with patch.object(reader,'request',side_effect=[[],[{}]]):
            with self.assertRaisesRegex(ValueError,'changed'):
                reader.detail('get_history_minute_time_data',1,'501023',20261023)

    def test_non_list_retried_not_empty(self):
        class Bad(API):
            def get_history_minute_time_data(self,*args):
                return None
        reader=Reader(Bad,io.StringIO())
        with patch('probe_hikyuu_detail_market_day.time.sleep'):
            with self.assertRaises(ConnectionError):
                reader.detail('get_history_minute_time_data',1,'501023',20261023)
        self.assertEqual(reader.requests,3)
        self.assertEqual(reader.retries,2)

    def test_capture_resume_and_hash_verification(self):
        with tempfile.TemporaryDirectory() as directory, patch('probe_hikyuu_detail_market_day.time.sleep'):
            folder=Path(directory)
            identity=dict(market='SH',code='501023',kind='FUND')
            receipt,reused=capture(folder,identity,20261023,'plan',API)
            self.assertFalse(reused)
            self.assertIn('SINGLE_RECORD_REVIEW',receipt['datasets']['TRANSACTION']['flags'])
            second,reused=capture(folder,identity,20261023,'plan',lambda: self.fail('Must not reconnect'))
            self.assertTrue(reused)
            self.assertEqual(receipt,second)
            groups=summarize([receipt],20261023)
            self.assertEqual(next(x for x in groups if x['kind']=='FUND' and x['dataset']=='TIMELINE')['securities'],1)
            (folder/'payload.json.gz').write_bytes(b'tampered')
            with self.assertRaisesRegex(ValueError,'hash'):
                capture(folder,identity,20261023,'plan',API)

    def test_source_change_leaves_no_success_receipt(self):
        class Moving(API):
            calls=0
            def get_history_minute_time_data(self,*args):
                self.calls+=1
                return [dict(price=self.calls,vol=1)]*240
        with tempfile.TemporaryDirectory() as directory, patch('probe_hikyuu_detail_market_day.time.sleep'):
            with self.assertRaisesRegex(ValueError,'changed'):
                capture(Path(directory),dict(market='SH',code='501023',kind='FUND'),20261023,'plan',Moving)
            self.assertFalse((Path(directory)/'receipt.json').exists())

    def test_day_reference_does_not_substitute_other_date(self):
        bars=[dict(year=2026,month=10,day=22,vol=10)]
        self.assertEqual(day_rows(bars,20261023),[])

    def test_positive_day_with_zero_detail_requires_review(self):
        class Positive(API):
            def get_security_bars(self,*args):
                return [dict(year=2026,month=10,day=23,vol=100)]
        with tempfile.TemporaryDirectory() as directory, patch('probe_hikyuu_detail_market_day.time.sleep'):
            receipt,_=capture(Path(directory),dict(market='SH',code='501023',kind='FUND'),20261023,'plan',Positive)
            for value in receipt['datasets'].values():
                self.assertIn('POSITIVE_DAY_VOLUME_WITH_EMPTY_OR_ZERO_DETAIL_REVIEW',value['flags'])


if __name__=='__main__':
    unittest.main()
