from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest.daily_market_insert import insert_missing


class FakeDB:
    def __init__(self, rows=(), fail=False):
        self.data=list(rows)
        self.fail=fail
        self.writes=[]
        self.query_finished=True
    def rows(self, sql, **kwargs):
        if 'system.query_log' in sql:
            return [{'n': int(self.query_finished)}]
        return sorted((dict(row) for row in self.data),key=lambda row:row['date'])
    def request(self, statement, **kwargs):
        self.writes.append((statement,kwargs))
        self.data.extend(json.loads(line) for line in statement.split('\n')[1:])
        if self.fail: raise TimeoutError('send outcome unknown')


class DailyInsertTests(unittest.TestCase):
    def setUp(self):
        zone=timezone(timedelta(hours=8))
        epoch=int(datetime(2026,11,4,15,tzinfo=zone).timestamp())
        self.row=dict(market='SH',code='600519',date=epoch,open=12000,high=13000,
                      low=11000,close=12500,amount=123456,volume=100000)
        self.second=dict(self.row,date=epoch+60)
        self.sha='a'*64
    def apply(self, db, root, rows=None):
        return insert_missing(db,'min_k','600519.SH','2026-11-04',rows or [self.row],root,self.sha)
    def test_partial_fill_and_replay_are_idempotent(self):
        db=FakeDB([self.row])
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            first=self.apply(db,root,[self.row,self.second])
            replay=self.apply(db,root,[self.row,self.second])
        self.assertEqual((first['inserted_rows'],first['identical_rows']), (1,1))
        self.assertEqual((replay['replay'],replay['inserted_this_run'],len(db.writes)),(True,0,1))
        self.assertTrue(db.writes[0][1]['query_id'].startswith('terminal-daily-insert-'))
    def test_unknown_send_with_exact_readback_is_reconciled_without_reinsert(self):
        db=FakeDB(fail=True)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            with self.assertRaises(TimeoutError): self.apply(db,root)
            result=self.apply(db,root)
            self.assertTrue(result['recovered_from_unknown_outcome'])
            self.assertTrue(result['replay'])
            self.assertEqual(result['inserted_this_run'],0)
        self.assertEqual(len(db.writes),1)

    def test_partial_prior_state_is_not_retried_even_if_after_matches(self):
        db=FakeDB([self.row],fail=True)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            with self.assertRaises(TimeoutError): self.apply(db,root,[self.row,self.second])
            with self.assertRaisesRegex(ValueError,'do not retry'):
                self.apply(db,root,[self.row,self.second])
        self.assertEqual(len(db.writes),1)

    def test_exact_readback_without_query_finish_remains_unresolved(self):
        db=FakeDB(fail=True)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            with self.assertRaises(TimeoutError): self.apply(db,root)
            db.query_finished=False
            with self.assertRaisesRegex(ValueError,'no completed query evidence'):
                self.apply(db,root)
            db.query_finished=True
            self.assertTrue(self.apply(db,root)['recovered_from_unknown_outcome'])
        self.assertEqual(len(db.writes),1)

    def test_legacy_uncertain_marker_without_timestamp_does_not_scan_or_retry(self):
        db=FakeDB(fail=True)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            with self.assertRaises(TimeoutError): self.apply(db,root)
            marker=Path(root)/'insert-attempt.json'
            value=json.loads(marker.read_text())
            del value['started_at']
            marker.write_text(json.dumps(value),encoding='utf-8')
            with self.assertRaisesRegex(ValueError,'requires reconciliation'):
                self.apply(db,root)
        self.assertEqual(len(db.writes),1)

    def test_readback_is_rechecked_after_query_finishes(self):
        class LateDuplicateDB(FakeDB):
            def rows(self, sql, **kwargs):
                if 'system.query_log' in sql:
                    self.data.append(dict(self.data[0]))
                return super().rows(sql, **kwargs)
        db=LateDuplicateDB(fail=True)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            with self.assertRaises(TimeoutError): self.apply(db,root)
            with self.assertRaisesRegex(ValueError,'Duplicate or excessive target rows'):
                self.apply(db,root)
        self.assertEqual(len(db.writes),1)

    def test_unknown_send_with_partial_readback_does_not_reinsert(self):
        db=FakeDB(fail=True)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            with self.assertRaises(TimeoutError): self.apply(db,root,[self.row,self.second])
            db.data.pop()
            with self.assertRaisesRegex(ValueError,'do not retry'):
                self.apply(db,root,[self.row,self.second])
        self.assertEqual(len(db.writes),1)

    def test_crash_after_receipt_before_marker_finishes_without_reinsert(self):
        from historical.hikyuu.ingest.daily_market_insert import _save
        db=FakeDB()
        def interrupt(path, data):
            if path.name == 'insert-attempt.json' and data.get('status') == 'VERIFIED':
                raise OSError('journal completion interrupted')
            return _save(path, data)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            with patch('historical.hikyuu.ingest.daily_market_insert._save', side_effect=interrupt):
                with self.assertRaises(OSError): self.apply(db,root)
            result=self.apply(db,root)
            self.assertTrue(result['replay'])
            self.assertTrue(result['recovered_from_unknown_outcome'])
            self.assertEqual(result['inserted_this_run'],0)
        self.assertEqual(len(db.writes),1)
    def test_conflict_and_duplicate_fail_before_writing(self):
        for target in ([dict(self.row,close=12000)],[self.row,self.row]):
            db=FakeDB(target)
            with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
                with self.assertRaises(ValueError): self.apply(db,root)
            self.assertEqual(db.writes,[])
    def test_rejects_wrong_period_and_target_identity(self):
        db=FakeDB()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            with self.assertRaisesRegex(ValueError,'outside'):
                self.apply(db,root,[dict(self.row,date=self.row['date']+86400)])
            with self.assertRaisesRegex(ValueError,'identity'):
                self.apply(db,root,[dict(self.row,code='000001')])
        self.assertEqual(db.writes,[])


if __name__ == '__main__':
    unittest.main()
