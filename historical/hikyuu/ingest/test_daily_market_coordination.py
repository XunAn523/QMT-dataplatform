import unittest
from contextlib import nullcontext
from unittest.mock import patch

from historical.hikyuu.ingest.daily_market_coordination import EXPECTED, TABLES, validate_layout, checked_writer_lock


class FakeDB:
    def __init__(self):
        self.tables=[dict(name=name,uuid='11111111-1111-1111-1111-111111111111',engine='MergeTree',partition_key='market')
                     for name in TABLES]
        self.columns=[dict(table=table,name=name,type=sorted(types)[0],position=i)
                      for table in TABLES for i,(name,types) in enumerate(EXPECTED,1)]
    def rows(self,sql):
        return self.tables if 'system.tables' in sql else self.columns


class LayoutTests(unittest.TestCase):
    def test_valid_layout_identifies_all_tables(self):
        self.assertEqual(set(validate_layout(FakeDB())),TABLES)
    def test_changed_columns_or_engine_are_rejected(self):
        db=FakeDB()
        db.columns[0]['type']='Float64'
        with self.assertRaisesRegex(ValueError,'schema'): validate_layout(db)
        db=FakeDB()
        db.tables[0]['engine']='View'
        with self.assertRaisesRegex(ValueError,'identity'): validate_layout(db)
    def test_missing_table_is_rejected(self):
        db=FakeDB()
        db.tables.pop()
        with self.assertRaisesRegex(ValueError,'missing'): validate_layout(db)

    def test_long_period_market_partition_is_required(self):
        db=FakeDB()
        next(table for table in db.tables if table['name']=='week_k')['partition_key']='toYYYYMM(date)'
        with self.assertRaisesRegex(ValueError,'partition'): validate_layout(db)

    def test_pending_mutation_prevents_write_and_changed_uuid_is_detected(self):
        identity={'min_k':'11111111-1111-1111-1111-111111111111'}
        class DB:
            pending=True
            uuid=identity['min_k']
            def rows(self,sql):
                if 'system.mutations' in sql: return [dict(mutation_id='pending')] if self.pending else []
                return [dict(uuid=self.uuid,engine='MergeTree')]
        db=DB()
        with patch('historical.hikyuu.ingest.daily_market_coordination.writer_lock',return_value=nullcontext()):
            with self.assertRaisesRegex(ValueError,'unfinished'):
                with checked_writer_lock(db,'min_k',identity,'daily','minute'): self.fail('must not write')
            db.pending=False
            with self.assertRaisesRegex(ValueError,'identity changed'):
                with checked_writer_lock(db,'min_k',identity,'daily','minute'): db.uuid='changed'


if __name__ == '__main__':
    unittest.main()
