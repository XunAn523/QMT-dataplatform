from pathlib import Path
import tempfile
import unittest

from historical.hikyuu.ingest.daily_market_revision import revise_owned
from historical.hikyuu.ingest.long_period_revision_plan import digest


class FakeDB:
    def __init__(self, before, after, fail=False):
        self.current=[dict(before)]
        self.after=after
        self.fail=fail
        self.writes=[]
    def rows(self, sql):
        return [dict(row) for row in self.current]
    def request(self, statement, **kwargs):
        self.writes.append((statement,kwargs))
        self.current=[dict(self.after)]
        if self.fail: raise TimeoutError('unknown mutation outcome')


class DailyRevisionTests(unittest.TestCase):
    def setUp(self):
        self.old=dict(market='SH',code='600519',date=1794067200,open=12000,high=12400,
                      low=11900,close=12300,amount=123456,volume=120000)
        self.new=dict(self.old,volume=121000)
        body=dict(schema='terminal-daily-owned-period-receipt-v1',status='VERIFIED',table='week_k',
                  as_of='2026-11-03',snapshot_sha256='a'*64,row=self.old)
        self.prior=dict(data=body,sha256=digest(body))
    def apply(self,db,root):
        return revise_owned(db,'week_k','600519.SH',self.new,as_of='2026-11-04',snapshot_sha256='b'*64,
                            prior_receipt=self.prior,control=root)
    def test_revision_guard_and_replay(self):
        db=FakeDB(self.old,self.new)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            result=self.apply(db,root)
            replay=self.apply(db,root)
        self.assertEqual(result['mutations_this_run'],1)
        self.assertEqual((replay['replay'],replay['mutations_this_run'],len(db.writes)),(True,0,1))
        self.assertIn('volume=120000',db.writes[0][0])
        self.assertIn("IN PARTITION 'SH' WHERE market='SH'",db.writes[0][0])
        self.assertIn('mutations_sync=2',db.writes[0][0])
        self.assertTrue(db.writes[0][1]['query_id'].startswith('terminal-daily-revision-'))
    def test_unknown_result_is_never_resent(self):
        db=FakeDB(self.old,self.new,fail=True)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            with self.assertRaises(TimeoutError): self.apply(db,root)
            with self.assertRaisesRegex(ValueError,'do not retry'): self.apply(db,root)
        self.assertEqual(len(db.writes),1)

    def test_each_market_uses_its_own_partition(self):
        for market in ('SH','SZ','BJ'):
            with self.subTest(market=market), tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
                old=dict(self.old,market=market)
                new=dict(old,volume=121000)
                body=dict(schema='terminal-daily-owned-period-receipt-v1',status='VERIFIED',table='week_k',
                          as_of='2026-11-03',snapshot_sha256='a'*64,row=old)
                db=FakeDB(old,new)
                revise_owned(db,'week_k','600519.'+market,new,as_of='2026-11-04',snapshot_sha256='b'*64,
                             prior_receipt=dict(data=body,sha256=digest(body)),control=root)
                self.assertIn("IN PARTITION '"+market+"' WHERE market='"+market+"'",db.writes[0][0])
    def test_external_change_is_not_overwritten(self):
        db=FakeDB(dict(self.old,volume=999),self.new)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            with self.assertRaisesRegex(ValueError,'OWNED_ROW_CHANGED_REVIEW'): self.apply(db,root)
        self.assertEqual(db.writes,[])


if __name__ == '__main__':
    unittest.main()
