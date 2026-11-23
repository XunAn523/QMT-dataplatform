from datetime import datetime, timedelta, timezone
from pathlib import Path
import unittest
from unittest.mock import Mock
import pandas as pd

from historical.hikyuu.ingest.collect_daily_market_candidate import collect_candidate, LONG


class DailyCandidateTests(unittest.TestCase):
    def setUp(self):
        self.api = Mock()
        labels = {'1w':'20261108','1mon':'20261130','1q':'20261231','1hy':'20261231','1y':'20261231'}
        def get(fields,codes,**kwargs):
            period=kwargs['period']
            label=labels.get(period,'20261103' if period=='1d' else '20261103150000')
            frame=pd.DataFrame([dict(time=1,open=1,high=1,low=1,close=1,volume=12,amount=13)],index=[label])
            return {'600519.SH':frame}
        self.api.get_market_data_ex.side_effect=get
        self.at=datetime(2026,11,3,16,0,tzinfo=timezone(timedelta(hours=8)))

    def test_current_day_requests_direct_candidates_and_preserves_raw(self):
        report, files = collect_candidate(self.api,'600519.SH','2026-11-03',self.at)
        self.assertEqual(len(report['periods']),12)
        self.assertTrue(all(p['status']=='SOURCE_CAPTURED_NOT_ACCEPTED' for p in report['periods']))
        self.assertEqual(report['volume_policy'],'SOURCE_UNCHANGED')
        self.assertIn(b'20261108',files['1w-raw.csv'])
        self.assertIn(b'20261103150000',files['2h-raw.csv'])
        self.assertFalse(report['database_written'])
        self.assertFalse(report['historical_asof_verified'])
        self.assertEqual(self.api.download_history_data.call_count,4)
        self.assertTrue(all(call.kwargs['dividend_type']=='none' and call.kwargs['fill_data'] is False
                            for call in self.api.get_market_data_ex.call_args_list))

    def test_late_capture_never_fabricates_old_asof_long_periods(self):
        late=self.at+timedelta(days=1)
        report, files=collect_candidate(self.api,'600519.SH','2026-11-03',late)
        for item in report['periods']:
            if item['period'] in LONG:
                self.assertEqual(item['status'],'RETROSPECTIVE_ASOF_UNAVAILABLE')
                self.assertNotIn(item['period']+'-raw.csv',files)
        self.assertEqual(self.api.get_market_data_ex.call_count,7)

    def test_unknown_or_partial_source_is_not_called_complete(self):
        self.api.get_market_data_ex.side_effect=lambda fields,codes,**kwargs: {}
        self.api.download_history_data.side_effect=RuntimeError('unavailable')
        report,files=collect_candidate(self.api,'600519.SH','2026-11-03',self.at)
        self.assertEqual(files,{})
        self.assertTrue(all(p['status']=='NO_FRAME_UNRESOLVED' for p in report['periods']))
        self.assertTrue(all(d['status']=='REQUEST_FAILED' for d in report['downloads']))

    def test_transient_query_error_is_retried_without_a_second_download(self):
        original=self.api.get_market_data_ex.side_effect
        attempts={}
        def get(fields,codes,**kwargs):
            period=kwargs['period']
            attempts[period]=attempts.get(period,0)+1
            if period=='1m' and attempts[period]==1:
                raise TimeoutError('temporary failure')
            return original(fields,codes,**kwargs)
        self.api.get_market_data_ex.side_effect=get
        report,_=collect_candidate(self.api,'600519.SH','2026-11-03',self.at)
        self.assertEqual(attempts['1m'],2)
        self.assertEqual(next(p for p in report['periods'] if p['period']=='1m')['status'],
                         'SOURCE_CAPTURED_NOT_ACCEPTED')
        self.assertEqual(self.api.download_history_data.call_count,4)

    def test_missing_frame_is_retried_but_never_called_a_suspension(self):
        self.api.get_market_data_ex.side_effect=lambda *_args,**_kwargs: {}
        report,_=collect_candidate(self.api,'600519.SH','2026-11-03',self.at)
        self.assertEqual(self.api.get_market_data_ex.call_count,24)
        self.assertTrue(all(p['status']=='NO_FRAME_UNRESOLVED' for p in report['periods']))

    def test_empty_frame_is_retried_once_and_preserves_returned_values(self):
        original=self.api.get_market_data_ex.side_effect
        attempts={}
        def get(fields,codes,**kwargs):
            period=kwargs['period']
            attempts[period]=attempts.get(period,0)+1
            if period=='1m' and attempts[period]==1:
                return {codes[0]:pd.DataFrame()}
            return original(fields,codes,**kwargs)
        self.api.get_market_data_ex.side_effect=get
        report,files=collect_candidate(self.api,'600519.SH','2026-11-03',self.at)
        self.assertEqual(attempts['1m'],2)
        self.assertEqual(next(p for p in report['periods'] if p['period']=='1m')['status'],
                         'SOURCE_CAPTURED_NOT_ACCEPTED')
        self.assertIn(b'20261103150000',files['1m-raw.csv'])

    def test_cannot_capture_current_trading_day_before_1530(self):
        with self.assertRaisesRegex(ValueError,'15:30'):
            collect_candidate(self.api,'600519.SH','2026-11-03',self.at.replace(hour=15,minute=29))
        self.api.download_history_data.assert_not_called()

    def test_capture_allowed_at_1530(self):
        report,_=collect_candidate(self.api,'600519.SH','2026-11-03',self.at.replace(hour=15,minute=30))
        self.assertEqual(len(report['periods']),12)

    def test_missing_current_period_keeps_source_for_review(self):
        old_get=self.api.get_market_data_ex.side_effect
        def get(fields,codes,**kwargs):
            result=old_get(fields,codes,**kwargs)
            if kwargs['period']=='1w':
                result['600519.SH'].index=['20261101']
            return result
        self.api.get_market_data_ex.side_effect=get
        report,files=collect_candidate(self.api,'600519.SH','2026-11-03',self.at)
        entry=next(p for p in report['periods'] if p['period']=='1w')
        self.assertEqual(entry['status'],'EXPECTED_LABEL_NOT_RETURNED')
        self.assertIn(b'20261101',files['1w-full-response.csv'])

    def test_duplicate_source_index_is_retained_and_marked_for_review(self):
        old_get=self.api.get_market_data_ex.side_effect
        def get(fields,codes,**kwargs):
            result=old_get(fields,codes,**kwargs)
            if kwargs['period']=='1m':
                frame=result['600519.SH']
                result['600519.SH']=pd.concat([frame,frame])
            return result
        self.api.get_market_data_ex.side_effect=get
        report,files=collect_candidate(self.api,'600519.SH','2026-11-03',self.at)
        entry=next(p for p in report['periods'] if p['period']=='1m')
        self.assertEqual(entry['status'],'SOURCE_INDEX_REVIEW')
        self.assertEqual(files['1m-raw.csv'].count(b'20261103150000'),2)


if __name__ == '__main__':
    unittest.main()
