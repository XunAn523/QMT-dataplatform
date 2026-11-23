import json
from pathlib import Path
import re
import tempfile
import unittest

from probe_hikyuu_detail_write_recovery import (LostAcknowledgement,reconcile,callbacks,exercise)
from probe_hikyuu_detail_isolated import fixtures


class FakeDB:
    readonly=False
    def __init__(self): self.tables={'timeline':[],'transdata':[]}; self.inserts=0
    def query(self,sql):
        table=re.search(r'hku_data\.([a-z_]+)',sql).group(1)
        if sql.startswith('CREATE TABLE'):
            self.tables[table]=[]
        elif sql.startswith('INSERT INTO'):
            if 'SETTINGS async_insert=0 FORMAT JSONEachRow' not in sql: raise AssertionError('Not synchronous')
            self.tables[table].extend(json.loads(s) for s in sql.splitlines()[1:])
            self.inserts+=1
        else: raise AssertionError('Unexpected mutation')
    def rows(self,sql):
        table=re.search(r'hku_data\.([a-z_]+)',sql).group(1)
        market=re.search("market='([^']+)'",sql).group(1)
        code=re.search("code='([^']+)'",sql).group(1)
        return [r.copy() for r in self.tables[table] if (r['market'],r['code'])==(market,code)]


class RecoveryTests(unittest.TestCase):
    def test_ack_loss_reconciles_duplicate_multiset_without_second_insert(self):
        source=[dict(value=1)]*2
        live=[]
        writes=[]
        def insert(rows): live.extend(rows); writes.append(True)
        def fail(): raise LostAcknowledgement()
        with tempfile.TemporaryDirectory() as directory:
            folder=Path(directory)
            with self.assertRaises(LostAcknowledgement):
                reconcile(source,lambda:live,insert,folder,fail)
            self.assertFalse((folder/'receipt.json').exists())
            self.assertEqual(reconcile(source,lambda:live,insert,folder),'REUSED')
            self.assertEqual(reconcile(source,lambda:live,insert,folder),'REUSED')
            self.assertEqual(len(writes),1)
            self.assertEqual(len(live),2)

    def test_partial_conflicting_or_extra_target_never_written(self):
        source=[dict(value=1)]*2
        for actual in ([dict(value=1)], [dict(value=2)]*2, source*2):
            with tempfile.TemporaryDirectory() as directory:
                with self.assertRaisesRegex(ValueError,'partial or conflicting'):
                    reconcile(source,lambda:actual,lambda _:self.fail('No insert'),Path(directory))

    def test_pending_empty_never_blindly_retried(self):
        with tempfile.TemporaryDirectory() as directory:
            folder=Path(directory)
            def fail(_): raise ConnectionError('Uncertain outcome')
            with self.assertRaises(ConnectionError): reconcile([1],lambda:[],fail,folder)
            with self.assertRaisesRegex(ValueError,'empty target'):
                reconcile([1],lambda:[],lambda _:self.fail('No insert'),folder)

    def test_source_change_rejected_before_target_read(self):
        with tempfile.TemporaryDirectory() as directory:
            folder=Path(directory)
            reconcile([1],lambda:[1],lambda _:self.fail(),folder)
            with self.assertRaisesRegex(ValueError,'candidate changed'):
                reconcile([2],lambda:self.fail('No read'),lambda _:self.fail(),folder)

    def test_incomplete_write_leaves_intent_and_blocks_retry(self):
        live=[]
        with tempfile.TemporaryDirectory() as directory:
            folder=Path(directory)
            with self.assertRaisesRegex(ValueError,'Readback differs'):
                reconcile([1,2],lambda:live,lambda rows:live.append(rows[0]),folder)
            self.assertTrue((folder/'intent.json').exists())
            self.assertFalse((folder/'receipt.json').exists())
            with self.assertRaisesRegex(ValueError,'partial or conflicting'):
                reconcile([1,2],lambda:live,lambda _:self.fail(),folder)

    def test_sql_callback_scope_guards(self):
        row=fixtures()['transdata'][0]
        for table,rows in [('day_k',[row]),('transdata',[{**row,'code':"x' OR 1=1"}]),
                           ('transdata',[{**row,'date':0}])]:
            with self.assertRaises(ValueError): callbacks(FakeDB(),table,rows)

    def test_full_experiment_on_fake_sql_endpoint(self):
        with tempfile.TemporaryDirectory() as directory:
            db=FakeDB()
            result=exercise(db,fixtures(),Path(directory))
            self.assertEqual(result['resume'],{'REUSED':1,'INSERTED':7})
            self.assertEqual(result['replay'],{'REUSED':8})
            self.assertEqual(db.inserts,10)  # Eight units, two deliberately bad control tables.
            self.assertEqual(set(result['negative_controls'].values()),{'BLOCKED_WITHOUT_WRITE'})
            self.assertFalse(result['production_ready'])


if __name__=='__main__':
    unittest.main()
