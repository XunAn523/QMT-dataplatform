import datetime as dt
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import prepare_hikyuu_detail_oct26_targets as p
from probe_hikyuu_detail_captured_sample import convert


class TargetPreflightTests(unittest.TestCase):
    def fixture(self):
        row=dict(kind='EQUITY',type=1)
        payload=dict(TIMELINE=[dict(price=10,vol=1) for _ in range(240)],TRANSACTION=[])
        receipt=dict(kind='EQUITY',files={'payload.json.gz':'x'})
        item=dict(identity='SH600030',kind='EQUITY',dataset='TIMELINE',day=20261026,
                  source_files=receipt['files'],counts={'rows':240},annotations=[])
        return {'SH600030':row},payload,receipt,[item]

    def test_mapping_date_is_explicit_and_default_remains_23(self):
        payload=dict(TIMELINE=[],TRANSACTION=[])
        trans=[dict(time='10:00',price=10,vol=1,buyorsell=8)]
        old,_,_=convert('SH600030',1,payload,trans)
        new=p.encode_selected('SH600030','transdata',payload,trans)
        self.assertEqual(new[0]['date']-old['transdata'][0]['date'],3*86400)
        self.assertEqual(new[0]['buyorsell'],8)
        self.assertEqual(new[0]['date'],p.START+10*3600)

    def build(self,root,actual=None,valid=1,payload_override=None):
        scope,payload,receipt,items=self.fixture()
        if payload_override is not None: payload=payload_override
        meta={'SH600030':[dict(type=1,valid=valid,startDate=20200101,endDate=99999999)]}
        before={'timeline':{'SH600030':len(actual)} if actual else {},'transdata':{}}
        with patch.object(p,'schema',return_value={}),patch.object(p,'stock_metadata',return_value=meta), \
             patch.object(p,'inventory',return_value=before),patch.object(p,'target_rows',return_value=actual or []), \
             patch.object(p,'verify_receipt',return_value=(receipt,payload)),patch.object(p,'ordered_pages',return_value=[]):
            return p.build(SimpleNamespace(readonly=True),SimpleNamespace(readonly=True),root,root,scope,items)

    def test_empty_candidate_is_pinned_without_writes(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            result=self.build(root)
            self.assertEqual(result['target_states'],{'EMPTY_CANDIDATE':1})
            self.assertEqual(result['new_rows_if_published'],240)
            self.assertFalse(result['publication_authorized'])
            plan=json.loads((root/'plan.json').read_text())
            self.assertEqual(plan['day'],20261026)
            self.assertTrue(plan['target_recheck_required_before_publish'])

    def test_target_conflict_and_metadata_hold_are_not_eligible(self):
        actual=[dict(market='SH',code='600030',date=p.START+36000,price=1,vol=1)]
        with tempfile.TemporaryDirectory() as folder:
            result=self.build(Path(folder),actual,valid=0)
            self.assertEqual(result['blocked_units'],1)
            self.assertIn('METADATA_REQUIRES_REVIEW',result['blocked_examples'][0]['blockers'])
            self.assertIn('EXISTING_TARGET_CONFLICT',result['blocked_examples'][0]['blockers'])

    def test_unencodable_or_partial_candidate_is_held(self):
        _,payload,_,_=self.fixture()
        payload['TIMELINE'][0]['vol']=-1
        with tempfile.TemporaryDirectory() as folder:
            result=self.build(Path(folder),payload_override=payload)
            self.assertEqual(result['target_states'],{'NOT_COMPARED_ENCODING_HELD':1})
            self.assertEqual(result['blocked_units'],1)
            self.assertEqual(result['new_rows_if_published'],0)

    def test_rejects_writable_database(self):
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaisesRegex(ValueError,'Read-only'):
                p.build(SimpleNamespace(readonly=False),SimpleNamespace(readonly=True),Path(folder),Path(folder),{},[])

    def test_screening_hash_mismatch_is_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            (root/'report.json').write_text('{}')
            (root/'screening.jsonl').write_text('')
            with self.assertRaisesRegex(ValueError,'pinned complete'): p.candidates(root,{})

    def test_full_screening_binding_and_index_exclusion(self):
        scope={f'SZ{i:06d}':{'kind':'EQUITY'} for i in range(3400)}
        rows=[dict(identity=i,dataset=d,kind='EQUITY',day=20261026,
                   review_state='READY_FOR_TARGET_RECHECK',review_blockers=[],publication_authorized=False)
              for i in scope for d in ('TIMELINE','TRANSACTION')]
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            raw=b''.join(p.canonical(row)+b'\n' for row in rows)
            digest=hashlib.sha256(raw).hexdigest()
            (root/'screening.jsonl').write_bytes(raw)
            report=dict(status='TDX_DETAIL_OCT26_SOURCE_SCREENED_NO_WRITES',production_writes=False,
                        day=20261026,source_plan_sha256=p.PLAN_SHA,screening_sha256=digest,publication_authorized=False)
            (root/'report.json').write_bytes(p.canonical(report))
            with patch.object(p,'SCREEN_SHA',digest):
                self.assertEqual(len(p.candidates(root,scope)),6800)
                rows[0]['kind']='INDEX'
                bad=b''.join(p.canonical(row)+b'\n' for row in rows)
                (root/'screening.jsonl').write_bytes(bad)
                report['screening_sha256']=hashlib.sha256(bad).hexdigest()
                (root/'report.json').write_bytes(p.canonical(report))
                with self.assertRaisesRegex(ValueError,'pinned complete'): p.candidates(root,scope)
                with patch.object(p,'SCREEN_SHA',report['screening_sha256']):
                    with self.assertRaisesRegex(ValueError,'candidate scope'): p.candidates(root,scope)


if __name__=='__main__': unittest.main()
