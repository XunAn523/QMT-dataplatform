import json
from pathlib import Path
import tempfile
import unittest

from historical.hikyuu.ingest.daily_scratch_publication import publish


class DB:
    def __init__(self, rows=(), fail_after_write=False):
        self.data = list(rows)
        self.writes = 0
        self.fail_after_write = fail_after_write
    def rows(self, sql):
        return sorted((dict(row) for row in self.data), key=lambda row:row['date'])
    def query(self, sql):
        self.writes += 1
        self.data.extend(json.loads(line) for line in sql.split('\n')[1:])
        if self.fail_after_write:
            raise TimeoutError('unknown write outcome')


class ScratchPublicationTests(unittest.TestCase):
    def setUp(self):
        self.one = dict(market='SH',code='600519',date=1793690000,open=12000,high=13000,
                        low=11000,close=12500,amount=123456,volume=100000)
        self.two = dict(self.one, date=self.one['date']+60)
        self.sha = 'a'*64

    def test_partial_insert_and_replay_do_not_duplicate(self):
        db = DB([self.one])
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            first = publish(db,'min_k','600519.SH',[self.one,self.two],tmp,self.sha)
            again = publish(db,'min_k','600519.SH',[self.one,self.two],tmp,self.sha)
            self.assertEqual((first['inserted_rows'],first['identical_rows']), (1,1))
            self.assertEqual((again['replay'],again['inserted_this_run'],db.writes), (True,0,1))

    def test_uncertain_send_never_retries_even_if_data_arrived(self):
        db = DB(fail_after_write=True)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            with self.assertRaises(TimeoutError): publish(db,'min_k','600519.SH',[self.one],tmp,self.sha)
            with self.assertRaisesRegex(ValueError, 'no retry'):
                publish(db,'min_k','600519.SH',[self.one],tmp,self.sha)
            self.assertEqual(db.writes, 1)

    def test_conflict_or_duplicate_never_writes(self):
        for rows in ([dict(self.one,close=12000)], [self.one,self.one]):
            db = DB(rows)
            with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
                with self.assertRaises(ValueError): publish(db,'min_k','600519.SH',[self.one],tmp,self.sha)
                self.assertEqual(db.writes,0)

    def test_target_change_between_checks_prevents_write(self):
        class ChangingDB(DB):
            def rows(self, sql):
                self.calls = getattr(self,'calls',0)+1
                return [] if self.calls == 1 else [self.one]
        db = ChangingDB()
        db.one = self.one
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            with self.assertRaisesRegex(ValueError,'changed'):
                publish(db,'min_k','600519.SH',[self.one],tmp,self.sha)
            self.assertEqual(db.writes,0)


if __name__ == '__main__':
    unittest.main()
