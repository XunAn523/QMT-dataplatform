import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from historical.hikyuu.ingest.recent_write_guard import guard_short,guard_closed,guard_daily


class RecentWriteGuardTests(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory(dir=Path.cwd())
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.daily=self.root/'daily'; self.daily.mkdir()
        self.recent=self.root/'recent'; self.recent.mkdir()
        self.plan='a'*64; self.other='b'*64; self.bundle='c'*64
        (self.recent/self.plan).mkdir()
        (self.recent/self.other).mkdir()

    def attempt(self,root,day,table,digest,status='INSERT_PENDING_OR_ATTEMPTED'):
        p=root/'runs'/day/'600900_SH'/table/digest
        p.mkdir(parents=True,exist_ok=True)
        identity=dict(table=table,code='600900.SH',trade_day=day,bundle_sha256=digest)
        query_id='terminal-daily-insert-'+'1'*32
        item=dict(status=status,identity=identity,query_id=query_id)
        (p/'insert-attempt.json').write_text(json.dumps(item))
        if status=='VERIFIED':
            (p/'insert-completed.json').write_text(json.dumps(dict(status='DAILY_PERIOD_INSERT_VERIFIED',
                                                                      identity=identity,query_id=query_id)))

    def test_pending_daily_or_other_plan_cannot_be_bypassed_by_new_bundle(self):
        self.attempt(self.daily,'2026-10-28','min_k','d'*64)
        with self.assertRaisesRegex(ValueError,'reconciliation'):
            guard_short(self.daily,self.recent,self.plan,'min_k','600900.SH','2026-10-28',self.bundle)
        self.attempt(self.daily,'2026-10-28','min_k','d'*64,'VERIFIED')
        self.attempt(self.recent/self.other,'2026-10-28','min_k','e'*64)
        with self.assertRaisesRegex(ValueError,'reconciliation'):
            guard_short(self.daily,self.recent,self.plan,'min_k','600900.SH','2026-10-28',self.bundle)
        self.attempt(self.recent/self.other,'2026-10-28','min_k','e'*64,'VERIFIED')
        guard_short(self.daily,self.recent,self.plan,'min_k','600900.SH','2026-10-28',self.bundle)
        receipt=self.recent/self.other/'runs'/'2026-10-28'/'600900_SH'/'min_k'/('e'*64)/'insert-completed.json'
        receipt.write_text('{}')
        with self.assertRaisesRegex(ValueError,'reconciliation'):
            guard_short(self.daily,self.recent,self.plan,'min_k','600900.SH','2026-10-28',self.bundle)

    def test_current_bundle_remains_for_insert_journal_to_reconcile(self):
        self.attempt(self.recent/self.plan,'2026-10-28','min_k',self.bundle)
        guard_short(self.daily,self.recent,self.plan,'min_k','600900.SH','2026-10-28',self.bundle)

    def test_daily_blocks_unsettled_recent_insert(self):
        self.attempt(self.recent/self.plan,'2026-10-28','min_k',self.bundle)
        with self.assertRaisesRegex(ValueError,'reconciliation'):
            guard_daily(self.recent,'min_k','600900.SH','2026-10-28')
        self.attempt(self.recent/self.plan,'2026-10-28','min_k',self.bundle,'VERIFIED')
        guard_daily(self.recent,'min_k','600900.SH','2026-10-28')

    def test_daily_blocks_unsettled_recent_closed_period(self):
        p=self.recent/self.other/'closed-runs'/'600900_SH'/'week_k'/'2026-11-01'/('e'*64)
        p.mkdir(parents=True)
        (p/'insert-attempt.json').write_text(json.dumps({'status':'INSERT_PENDING_OR_ATTEMPTED'}))
        with self.assertRaisesRegex(ValueError,'reconciliation'):
            guard_daily(self.recent,'week_k','600900.SH','2026-10-30')

    def test_pending_daily_long_period_and_other_closed_plan_are_blocked(self):
        self.attempt(self.daily,'2026-10-29','week_k','d'*64)
        with self.assertRaisesRegex(ValueError,'reconciliation'):
            guard_closed(self.daily,self.recent,self.plan,'week_k','600900.SH','2026-10-30',self.bundle)
        self.attempt(self.daily,'2026-10-29','week_k','d'*64,'VERIFIED')
        p=self.recent/self.other/'closed-runs'/'600900_SH'/'week_k'/'2026-11-01'/('e'*64)
        p.mkdir(parents=True)
        (p/'insert-attempt.json').write_text(json.dumps({'status':'INSERT_PENDING_OR_ATTEMPTED'}))
        with self.assertRaisesRegex(ValueError,'reconciliation'):
            guard_closed(self.daily,self.recent,self.plan,'week_k','600900.SH','2026-10-30',self.bundle)
        identity=dict(table='week_k',code='600900.SH',trade_day='2026-10-29',bundle_sha256='e'*64)
        query_id='terminal-daily-insert-'+'1'*32
        (p/'insert-attempt.json').write_text(json.dumps({'status':'VERIFIED','identity':identity,'query_id':query_id}))
        (p/'insert-completed.json').write_text(json.dumps({'status':'DAILY_PERIOD_INSERT_VERIFIED',
                                                           'identity':identity,'query_id':query_id}))
        guard_closed(self.daily,self.recent,self.plan,'week_k','600900.SH','2026-10-30',self.bundle)
        identity['trade_day']='2026-10-22'
        (p/'insert-attempt.json').write_text(json.dumps({'status':'VERIFIED','identity':identity,'query_id':query_id}))
        with self.assertRaisesRegex(ValueError,'reconciliation'):
            guard_closed(self.daily,self.recent,self.plan,'week_k','600900.SH','2026-10-30',self.bundle)

    def test_missing_root_and_invalid_plan_fail_closed(self):
        with self.assertRaisesRegex(ValueError,'missing'):
            guard_short(self.root/'missing',self.recent,self.plan,'min_k','600900.SH','2026-10-28',self.bundle)
        with self.assertRaisesRegex(ValueError,'Current recent journal missing'):
            guard_short(self.daily,self.recent,'f'*64,'min_k','600900.SH','2026-10-28',self.bundle)


if __name__=='__main__': unittest.main()
