import gzip
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import prepare_hikyuu_detail_daily_targets as p


class DailyTargetsTests(unittest.TestCase):
    def fixture(self,day=20261027):
        identity='SH600030'
        scope={identity:dict(kind='EQUITY',type=1)}
        payload=dict(TIMELINE=[dict(price=10,vol=1)]*240,TRANSACTION=[])
        receipt=dict(kind='EQUITY',files={'payload.json.gz':'x'})
        item=dict(identity=identity,kind='EQUITY',dataset='TIMELINE',day=day,
                  source_files=receipt['files'],counts={'rows':240},annotations=[])
        return scope,payload,receipt,[item]

    def test_mapping_is_day_specific_and_preserves_duplicate_records(self):
        _,payload,_,_=self.fixture()
        a=p.encode('SH600030','timeline',payload,[],20261026)
        b=p.encode('SH600030','timeline',payload,[],20261027)
        self.assertEqual(b[0]['date']-a[0]['date'],86400)
        self.assertEqual(len(b),240)
        trades=[dict(time='10:00',price=10,vol=1,buyorsell=8)]*2
        rows=p.encode('SH600030','transdata',payload,trades,20261027)
        self.assertEqual(rows[0],rows[1])
        self.assertEqual(rows[0]['buyorsell'],8)

    def build(self,root,actual=None,valid=1,day=20261027):
        scope,payload,receipt,selected=self.fixture(day)
        metadata={'SH600030':[dict(type=1,valid=valid,startDate=20200101,endDate=99999999)]}
        before={'timeline':{'SH600030':len(actual)} if actual else {},'transdata':{}}
        with patch.object(p,'schema',return_value={}),patch.object(p,'stock_metadata',return_value=metadata), \
             patch.object(p,'inventory',return_value=before),patch.object(p,'target_rows',return_value=actual or []), \
             patch.object(p,'verify_receipt',return_value=(receipt,payload)),patch.object(p,'ordered_pages',return_value=[]):
            return p.build(SimpleNamespace(readonly=True),SimpleNamespace(readonly=True),root,root,scope,selected,day,'a'*64,'b'*64)

    def test_empty_target_readonly_and_date_bound(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            report=self.build(root)
            self.assertEqual(report['target_states'],{'EMPTY_CANDIDATE':1})
            self.assertEqual(report['new_rows_if_published'],240)
            self.assertFalse(report['publication_authorized'])
            plan=json.loads((root/'plan.json').read_text())
            data=json.loads(gzip.decompress((root/plan['units'][0]['candidate_file']).read_bytes()))
            self.assertTrue(all(p.bounds(20261027)[0]<=r['date']<p.bounds(20261027)[1] for r in data))

    def test_conflict_invalid_metadata_and_writable_db_are_rejected(self):
        actual=[dict(market='SH',code='600030',date=p.bounds(20261027)[0]+36000,price=1,vol=1)]
        with tempfile.TemporaryDirectory() as folder:
            result=self.build(Path(folder),actual,valid=0)
            self.assertEqual(result['blocked_units'],1)
            self.assertIn('METADATA_REQUIRES_REVIEW',result['blocked_examples'][0]['blockers'])
            self.assertIn('EXISTING_TARGET_CONFLICT',result['blocked_examples'][0]['blockers'])
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaisesRegex(ValueError,'Read-only'):
                p.build(SimpleNamespace(readonly=False),SimpleNamespace(readonly=True),Path(folder),Path(folder),{},[],20261027,'a'*64,'b'*64)

    def test_screening_binding_and_index_block(self):
        scope={'SH600030':dict(kind='EQUITY')}
        rows=[dict(identity='SH600030',kind='EQUITY',dataset=d,day=20261027,review_state='READY_FOR_TARGET_RECHECK',review_blockers=[],publication_authorized=False) for d in p.TABLES]
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            raw=b''.join(p.canonical(row)+b'\n' for row in rows)
            digest=p.sha(raw)
            (root/'screening.jsonl').write_bytes(raw)
            report=dict(status='TDX_DETAIL_DAILY_SOURCE_SCREENED_NO_WRITES',production_writes=False,publication_authorized=False,day=20261027,source_plan_sha256='a'*64,screening_sha256=digest)
            (root/'report.json').write_bytes(p.canonical(report))
            self.assertEqual(len(p.candidates(root,scope,20261027,'a'*64,digest)),2)
            with self.assertRaisesRegex(ValueError,'pinned'): p.candidates(root,scope,20261026,'a'*64,digest)
            rows[0]['kind']='INDEX'
            raw=b''.join(p.canonical(row)+b'\n' for row in rows)
            digest=p.sha(raw)
            (root/'screening.jsonl').write_bytes(raw)
            report['screening_sha256']=digest
            (root/'report.json').write_bytes(p.canonical(report))
            with self.assertRaisesRegex(ValueError,'index data remain held'): p.candidates(root,scope,20261027,'a'*64,digest)


if __name__=='__main__': unittest.main()
