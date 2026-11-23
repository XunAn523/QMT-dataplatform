from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest

from historical.hikyuu.ingest.recover_daily_encoded_periods import eligible, reconcile
from historical.hikyuu.ingest.test_daily_market_process_symbol import FakeDB


@contextmanager
def lock(_table):
    yield


class DailyEncodedRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.code='159716.SZ'
        self.day='2026-11-04'
        self.sha='a'*64
        stamp=int(datetime(2026,11,4,11,30,tzinfo=timezone(timedelta(hours=8))).timestamp())
        self.rows=[dict(market='SZ',code='159716',date=stamp,open=866,high=866,low=866,
                        close=867,volume=15000,amount=1299)]
        self.evidence=dict(status='ENCODED_NOT_APPROVED',other_loss_rows=0,
                           source_ohlc_anomaly_rows=1,source_ohlc_anomaly_examples=[{'close':'0.867'}])

    def test_partial_period_identity_is_required(self):
        ack=dict(schema='terminal-daily-symbol-result-v1',code=self.code,trade_day=self.day,
                 plan_sha256=self.sha,bundle_sha256=self.sha,status='SYMBOL_PARTIAL_REQUIRES_REVIEW',
                 cache_cleanup_authorized=False,periods=[dict(table='min15_k',status='SOURCE_REVIEW_REQUIRED')])
        self.assertTrue(eligible(ack,self.code,self.day,self.sha,self.sha,'min15_k'))
        with self.assertRaises(ValueError): eligible(ack,self.code,self.day,'b'*64,self.sha,'min15_k')

    def test_preflight_publish_and_replay_preserve_source(self):
        db=FakeDB()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            kwargs=dict(code=self.code,day=self.day,table='min15_k',digest=self.sha,
                        rows=self.rows,evidence=self.evidence,control=root,lock_factory=lock)
            before=reconcile(db,execute=False,**kwargs)
            self.assertEqual(before['status'],'PREFLIGHT_PASSED')
            self.assertEqual(db.requests,[])
            first=reconcile(db,execute=True,**kwargs)
            again=reconcile(db,execute=True,**kwargs)
            self.assertEqual(first['inserted_this_run'],1)
            self.assertEqual(first['source_ohlc_anomaly_rows'],1)
            self.assertTrue(Path(first['quality_evidence']).is_file())
            self.assertEqual(again['inserted_this_run'],0)
            self.assertEqual(db.tables['min15_k'],self.rows)
            self.assertEqual(len(db.requests),1)

    def test_conflicting_target_is_not_overwritten(self):
        db=FakeDB()
        db.tables['min15_k']=[dict(self.rows[0],close=866)]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            result=reconcile(db,self.code,self.day,'min15_k',self.sha,self.rows,self.evidence,root,
                             execute=True,lock_factory=lock)
        self.assertEqual(result['status'],'TARGET_REQUIRES_REVIEW')
        self.assertEqual(db.requests,[])

    def test_uncertain_insert_is_never_blindly_retried(self):
        db=FakeDB(fail_table='min15_k')
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            kwargs=dict(code=self.code,day=self.day,table='min15_k',digest=self.sha,
                        rows=self.rows,evidence=self.evidence,control=root,lock_factory=lock,execute=True)
            with self.assertRaises(TimeoutError): reconcile(db,**kwargs)
            with self.assertRaisesRegex(ValueError,'Prior insert requires reconciliation'):
                reconcile(db,**kwargs)


if __name__=='__main__': unittest.main()
