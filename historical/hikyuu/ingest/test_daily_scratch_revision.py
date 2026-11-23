from pathlib import Path
import tempfile
import unittest

from historical.hikyuu.ingest.daily_scratch_revision import revise
from historical.hikyuu.ingest.long_period_revision_plan import digest


class FakeDB:
    def __init__(self, before, after, fail=False):
        self.current = [dict(before)]
        self.after = after
        self.fail = fail
        self.writes = 0
    def rows(self, sql):
        return [dict(row) for row in self.current]
    def query(self, sql):
        self.writes += 1
        self.current = [dict(self.after)]
        if self.fail: raise TimeoutError('unknown mutation outcome')


class ScratchRevisionTests(unittest.TestCase):
    def setUp(self):
        self.old = dict(market='SH',code='600519',date=1794067200,open=12000,high=12400,
                        low=11900,close=12300,amount=123456,volume=120000)
        self.new = dict(self.old,volume=121000)
        body = dict(schema='terminal-daily-owned-period-receipt-v1', status='VERIFIED', table='week_k',
                    as_of='2026-11-03', snapshot_sha256='a'*64, row=self.old)
        self.prior = dict(data=body,sha256=digest(body))
    def run_revision(self, db, tmp, **kwargs):
        return revise(db,'week_k','600519.SH',self.new,as_of='2026-11-04',snapshot_sha256='b'*64,
                      prior_receipt=kwargs.get('prior',self.prior),directory=tmp)
    def test_guarded_revision_and_replay(self):
        db = FakeDB(self.old,self.new)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            first = self.run_revision(db,tmp)
            replay = self.run_revision(db,tmp)
        self.assertEqual(first['mutations_this_run'],1)
        self.assertTrue(replay['replay'])
        self.assertEqual(db.writes,1)
    def test_unknown_outcome_never_retries(self):
        db = FakeDB(self.old,self.new,fail=True)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            with self.assertRaises(TimeoutError): self.run_revision(db,tmp)
            with self.assertRaisesRegex(ValueError,'no retry'): self.run_revision(db,tmp)
        self.assertEqual(db.writes,1)
    def test_external_preimage_change_is_held(self):
        db = FakeDB(dict(self.old,volume=999),self.new)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            with self.assertRaisesRegex(ValueError,'OWNED_ROW_CHANGED_REVIEW'):
                self.run_revision(db,tmp)
        self.assertEqual(db.writes,0)
    def test_untrusted_receipt_is_rejected(self):
        db = FakeDB(self.old,self.new)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            with self.assertRaises(ValueError): self.run_revision(db,tmp,prior=dict(self.prior,sha256='z'*64))
        self.assertEqual(db.writes,0)


if __name__ == '__main__':
    unittest.main()
