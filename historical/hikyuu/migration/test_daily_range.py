import contextlib
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from import_daily_range import dates, process_day
from prepare_first_daily_batch import convert


class RangeTests(unittest.TestCase):
    def test_range_bounds(self):
        self.assertEqual(len(dates('2024-03-08','2024-03-21')),14)
        for start,end in [('2024-03-06','2024-03-08'),('2024-03-08','2024-05-01'),('2026-10-09','2026-10-10')]:
            with self.assertRaises(ValueError): dates(start,end)

    def test_new_day_timestamp(self):
        row=self.source()
        self.assertEqual(convert(row,'2024-03-08')[0]['date'],1709827200)
        with self.assertRaises(ValueError): convert(row)

    @staticmethod
    def source():
        return dict(symbol='600000.SH',exchange='SH',trade_date='2024-03-08',bar_time='2024-03-08 00:00:00',
            epoch_seconds='1709827200',qmt_time_ms='1709827200000',open='10',high='10',low='10',close='10',
            amount='10000',volume='10',quality_status='valid')

    def test_full_batch_repeat_and_uncertain_send(self):
        source=self.source()
        candidate=convert(source,'2024-03-08')[0]
        ddl=[dict(database='hku_data',name='day_k',engine='MergeTree',create_table_query='unchanged')]
        class FakeDB:
            host='127.0.0.1'
            def __init__(self): self.target=[]; self.sends=0; self.fail=False
            def rows(self,sql):
                if 'system.tables' in sql: return ddl
                if 'system.mutations' in sql: return [dict(n=0)]
                if 'qmt_history_dev.qmt_kline' in sql: return [source]
                if 'hku_base.stock' in sql: return [dict(market='SH',code='600000',type=1)]
                if 'FROM hku_data.day_k' in sql: return self.target.copy()
                raise AssertionError(sql)
            def insert_once(self,rows,query_id):
                self.sends+=1
                if self.fail: raise TimeoutError('unknown result')
                self.target.extend(rows)
        def write(path,data): path.write_text(json.dumps(data))
        def worker(*args,**kwargs):
            payload=json.loads(kwargs['input'])
            self.assertEqual(payload['start'],202403080000)
            self.assertEqual(payload['end'],202403090000)
            actual=dict(table='day_k',market='SH',code='600000',datetime='2024-03-08 00:00:00',
                open=10,high=10,low=10,close=10,amount=1,volume=10)
            (Path(payload['out'])/'client-rows.json').write_text(json.dumps([actual]))
            return subprocess.CompletedProcess([],0,'','')
        with tempfile.TemporaryDirectory() as directory, patch('import_daily_range.durable_json',side_effect=write), patch('import_daily_range.subprocess.run',side_effect=worker), contextlib.redirect_stdout(io.StringIO()):
            root=Path(directory); auth=dict(usr='test',pwd='')
            db=FakeDB()
            self.assertEqual(process_day(db,auth,'2024-03-08',root,ddl)['status'],'IMPORTED_AND_VERIFIED')
            self.assertEqual(db.target,[candidate])
            self.assertEqual(process_day(db,auth,'2024-03-08',root,ddl)['status'],'ALREADY_PRESENT_AND_VERIFIED')
            self.assertEqual(db.sends,1)
            other=root/'uncertain';other.mkdir(); failed=FakeDB();failed.fail=True
            with self.assertRaises(TimeoutError): process_day(failed,auth,'2024-03-08',other,ddl)
            failed.fail=False
            with self.assertRaisesRegex(ValueError,'Previous send'): process_day(failed,auth,'2024-03-08',other,ddl)
            self.assertEqual(failed.sends,1)


if __name__=='__main__': unittest.main()
