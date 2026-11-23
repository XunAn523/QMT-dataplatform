import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import add_verified_stock_metadata as task


class FakeDB:
    def __init__(self):
        self.before=[dict(market='SH',code='600000',name='浦发银行',type=1,valid=1,
                          startDate=19991110,endDate=99999999)]
        self.stocks=copy.deepcopy(self.before)
        self.coverage=[dict(symbol=r['code']+'.'+r['market'],
                            first_date=f"{str(r['startDate'])[:4]}-{str(r['startDate'])[4:6]}-{str(r['startDate'])[6:]}",
                            last_date='2026-10-09',rows=1) for r in task.candidates()]
        self.ddl=[dict(database='hku_base',name='stock',engine='MergeTree',create_table_query='same')]
        self.sends=0;self.fail=False

    def rows(self,sql):
        if sql==task.DDL_SQL: return self.ddl
        if sql==task.PENDING_SQL: return [dict(n=0)]
        if sql==task.STOCK_SQL: return copy.deepcopy(self.stocks)
        if sql==task.source_sql(): return copy.deepcopy(self.coverage)
        if 'timezone()' in sql: return [dict(tz='Asia/Shanghai')]
        raise AssertionError(sql)

    def request(self,sql,settings):
        self.sends+=1
        assert sql.startswith('INSERT INTO hku_base.stock (market,code,name,type,valid,startDate,endDate)')
        if self.fail: raise TimeoutError('uncertain')
        self.stocks=sorted(self.stocks+task.candidates(),key=lambda r:(r['market'],r['code']))


class StockTests(unittest.TestCase):
    def run_case(self,db,out,execute=True):
        with patch.object(task,'durable_json',side_effect=lambda p,d:p.write_text(json.dumps(d))):
            return task.run(db,db.ddl,out,execute)

    def test_verified_new_rows_and_uncertain_send(self):
        with tempfile.TemporaryDirectory() as directory:
            db=FakeDB();out=Path(directory)
            self.assertEqual(self.run_case(db,out,False)['status'],'PREPARED')
            self.assertEqual(db.sends,0)
            self.assertEqual(self.run_case(db,out)['status'],'STOCK_METADATA_INSERTED_AND_VERIFIED')
            self.assertEqual(len(db.stocks),16)
            self.assertEqual(json.loads((out/'stock-before.json').read_text()),db.before)
            with self.assertRaisesRegex(ValueError,'Previous stock insert'):
                self.run_case(db,out)
            self.assertEqual(db.sends,1)

    def test_prelisting_and_existing_symbol_stop_before_write(self):
        for conflict in ('prelisting','existing','missing'):
            with self.subTest(conflict=conflict), tempfile.TemporaryDirectory() as directory:
                db=FakeDB()
                if conflict=='prelisting': db.coverage[0]['first_date']='2026-01-01'
                if conflict=='existing': db.stocks+=task.candidates()[:1]
                if conflict=='missing': db.coverage.pop()
                with self.assertRaises(ValueError): self.run_case(db,Path(directory))
                self.assertEqual(db.sends,0)

    def test_uncertain_insert_never_retried(self):
        with tempfile.TemporaryDirectory() as directory:
            db=FakeDB();db.fail=True;out=Path(directory)
            with self.assertRaises(TimeoutError): self.run_case(db,out)
            self.assertEqual(json.loads((out/'report.json').read_text())['status'],
                             'INSERT_OUTCOME_REQUIRES_REVIEW')
            db.fail=False
            with self.assertRaises(ValueError): self.run_case(db,out)
            self.assertEqual(db.sends,1)

    def test_listed_categories_and_dates(self):
        wanted=task.candidates()
        self.assertEqual(len(wanted),15)
        self.assertEqual({r['type'] for r in wanted},{1,8,9,11})
        self.assertEqual({(r['market'],r['code'],r['startDate']) for r in wanted
                          if r['code'] in ('301699','920268')},
                         {('SZ','301699',20260909),('BJ','920268',20260909)})


if __name__=='__main__': unittest.main()
