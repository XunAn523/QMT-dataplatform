import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import retire_legacy_daily_samples as task


class FakeDB:
    def __init__(self):
        self.target=task.originals();self.sends=0;self.fail=False;self.bad_source=False
        self.ddl=[dict(database='hku_data',name='day_k',engine='MergeTree',create_table_query='same')]

    def rows(self,sql):
        if sql==task.DDL_SQL: return self.ddl
        if sql==task.PENDING_SQL: return [dict(n=0)]
        if 'timezone()' in sql: return [dict(tz='Asia/Shanghai')]
        if sql==task.target_query(): return copy.deepcopy(self.target)
        if 'qmt_kline_1d_raw' in sql:
            day=next(day for day,*_ in task.VALUES if day in sql)
            old=task.originals()[[d for d,*_ in task.VALUES].index(day)]
            return [dict(symbol='600000.SH',exchange='SH',trade_date=day,bar_time=day+' 00:00:00',
                epoch_seconds=str(old['date']-28800),qmt_time_ms=str((old['date']-28800)*1000),
                open='9.35',high='9.43',low='9.25',close='9.28',amount='625374762',volume='670364',
                quality_status='invalid' if self.bad_source else 'valid')]
        raise AssertionError(sql)

    def request(self,sql,settings):
        self.sends+=1
        assert sql==task.delete_sql() and settings['mutations_sync']==2
        if self.fail: raise TimeoutError('uncertain')
        self.target=[]


class RetireTests(unittest.TestCase):
    def run_case(self,db,out,execute=True):
        with patch.object(task,'durable_json',side_effect=lambda p,d:p.write_text(json.dumps(d))):
            return task.retire(db,db.ddl,out,execute)

    def test_backup_before_exact_single_send(self):
        with tempfile.TemporaryDirectory() as directory:
            out=Path(directory);db=FakeDB()
            self.assertEqual(self.run_case(db,out,False)['status'],'PREPARED')
            self.assertEqual(db.sends,0)
            self.assertEqual(self.run_case(db,out)['status'],'FIVE_LEGACY_ROWS_RETIRED')
            self.assertEqual(json.loads((out/'original-five-backup.json').read_text()),task.originals())
            self.assertEqual(db.sends,1)
            with self.assertRaisesRegex(ValueError,'Previous deletion'): self.run_case(db,out)
            self.assertEqual(db.sends,1)

    def test_any_extra_or_changed_row_stops_before_write(self):
        for change in ('extra','value','missing','source'):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as directory:
                db=FakeDB()
                if change=='extra': db.target.append(dict(db.target[0],code='600001'))
                if change=='value': db.target[0]['volume']+=1
                if change=='missing': db.target.pop()
                if change=='source': db.bad_source=True
                with self.assertRaises(ValueError): self.run_case(db,Path(directory))
                self.assertEqual(db.sends,0)

    def test_uncertain_delete_cannot_retry(self):
        with tempfile.TemporaryDirectory() as directory:
            db=FakeDB();db.fail=True;out=Path(directory)
            with self.assertRaises(TimeoutError): self.run_case(db,out)
            self.assertEqual(json.loads((out/'report.json').read_text())['status'],'DELETE_OUTCOME_REQUIRES_REVIEW')
            db.fail=False
            with self.assertRaises(ValueError): self.run_case(db,out)
            self.assertEqual(db.sends,1)

    def test_delete_is_scoped_to_all_fields_of_five_pinned_rows(self):
        sql=task.delete_sql()
        self.assertEqual(sql.count("market='SH'"),5)
        self.assertEqual(sql.count("code='600000'"),5)
        for row in task.originals():
            self.assertIn('date=toDateTime(%d)' % row['date'],sql)
            for field in ('open','high','low','close','amount','volume'):
                self.assertIn('%s=%d' % (field,row[field]),sql)


if __name__=='__main__': unittest.main()
