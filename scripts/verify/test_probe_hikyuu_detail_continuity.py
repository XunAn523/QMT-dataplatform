from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from probe_hikyuu_detail_continuity import collect,review
from test_probe_hikyuu_detail_market_day import API


class ContinuityTests(unittest.TestCase):
    def test_checkpoint_resume_and_network_free_repeat(self):
        scope=[dict(market='SH',code=c,kind='FUND') for c in ('501023','510300')]
        with tempfile.TemporaryDirectory() as directory, patch('probe_hikyuu_detail_market_day.time.sleep'):
            root=Path(directory)
            first,_=collect(root,scope,[20261023],'plan',API,limit=1)
            self.assertEqual(first['completed'],1)
            self.assertGreater(first['fresh_successful_job_requests'],0)
            second,receipts=collect(root,scope,[20261023],'plan',API)
            self.assertEqual(second['reused'],1)
            self.assertEqual(second['completed'],2)
            third,again=collect(root,scope,[20261023],'plan',lambda:self.fail('No network allowed'))
            self.assertEqual(third['reused'],2)
            self.assertEqual(third['fresh_successful_job_requests'],0)
            self.assertEqual(receipts,again)
            result=review(root,receipts[0],'plan')
            self.assertEqual(result['disposition'],'RETAIN_RAW_REVIEW_REQUIRED')
            self.assertFalse(result['source_quality_approved'])

    def test_orphan_payload_without_receipt_is_refetched(self):
        scope=[dict(market='SH',code='501023',kind='FUND')]
        with tempfile.TemporaryDirectory() as directory, patch('probe_hikyuu_detail_market_day.time.sleep'):
            root=Path(directory)
            folder=root/'SH501023'/'20261023'
            folder.mkdir(parents=True)
            (folder/'payload.json.gz').write_bytes(b'incomplete prior attempt')
            result,_=collect(root,scope,[20261023],'plan',API)
            self.assertEqual(result['completed'],1)
            self.assertEqual(result['reused'],0)
            self.assertTrue((folder/'receipt.json').exists())

    def test_tampering_is_not_silently_refetched(self):
        scope=[dict(market='SH',code='501023',kind='FUND')]
        with tempfile.TemporaryDirectory() as directory, patch('probe_hikyuu_detail_market_day.time.sleep'):
            root=Path(directory)
            collect(root,scope,[20261023],'plan',API)
            (root/'SH501023'/'20261023'/'payload.json.gz').write_bytes(b'changed')
            result,_=collect(root,scope,[20261023],'plan',lambda:self.fail('Must not connect'))
            self.assertEqual(result['completed'],0)
            self.assertEqual(len(result['errors']),1)
            self.assertIn('hash',result['errors'][0]['error'])

    def test_source_errors_stop_after_three_jobs(self):
        def unavailable(): raise ConnectionError('offline')
        scope=[dict(market='SH',code=f'{i:06}',kind='FUND') for i in range(5)]
        with tempfile.TemporaryDirectory() as directory, patch('probe_hikyuu_detail_market_day.time.sleep'):
            result,_=collect(Path(directory),scope,[20261023],'plan',unavailable)
            self.assertEqual(len(result['errors']),3)
            self.assertEqual(result['completed'],0)


if __name__=='__main__':
    unittest.main()
