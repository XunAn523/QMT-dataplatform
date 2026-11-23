import copy
import gzip
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import prepare_hikyuu_detail_market_release as market
from test_prepare_hikyuu_detail_first_release import FakeDB,fixture
from probe_hikyuu_detail_captured_sample import convert
from review_hikyuu_detail_mapping import canonical,sha


def source(identity='SH600030',kind='EQUITY',stock_type=1):
    row=dict(market=identity[:2],code=identity[2:],kind=kind,type=stock_type)
    payload=dict(TIMELINE=[dict(price=11.44,vol=1)]*240,
                 TRANSACTION=[dict(time='10:00',price=11.44,vol=7,buyorsell=8)]*2,DAY_reference=[dict(vol=1)])
    receipt=dict(kind=kind,files={'payload.json.gz':'fixture','requests.jsonl.gz':'fixture'},
        datasets={k:dict(flags=[],status='EMPTY_END_OBSERVED') for k in ('TIMELINE','TRANSACTION')})
    metadata=[dict(type=stock_type,valid=1,startDate=20000101,endDate=99999999)]
    return row,receipt,payload,metadata


class MarketDB(FakeDB):
    def rows(self,sql):
        if 'GROUP BY market,code' in sql:
            table='timeline' if 'hku_data.timeline' in sql else 'transdata'
            return [dict(market=i[:2],code=i[2:],rows=len(r)) for (t,i),r in sorted(self.targets.items()) if t==table and r]
        if 'FROM hku_base.stock ORDER BY' in sql:
            return [dict(market=m,code=c,type=t,valid=1,startDate=20000101,endDate=99999999) for m,c,t in self.case['symbols']]
        return super().rows(sql)


class MarketTests(unittest.TestCase):
    def classify(self,row,receipt,payload,metadata):
        return market.classify(row['market']+row['code'],row,receipt,payload,payload['TRANSACTION'],metadata)

    def test_normal_multiset_and_fund_storage_unchanged(self):
        inputs=source('SH510300','FUND',5)
        item,values=self.classify(*inputs)
        self.assertEqual(item['reasons'],[])
        self.assertEqual(len(values['transdata']),2)
        self.assertEqual(values['transdata'][0],values['transdata'][1])
        self.assertEqual(values['transdata'][0]['price'],11440)

    def test_empty_single_zero_and_missing_day_are_held(self):
        for mode,reason in [('empty','EMPTY_SOURCE_NOT_CLASSIFIED'),('single','SINGLE_RECORD_REVIEW'),
                            ('zero','ALL_ZERO_VOLUME_REVIEW'),('day','DAY_REFERENCE_MISSING_OR_MULTIPLE_REVIEW')]:
            row,receipt,payload,metadata=source()
            if mode=='empty': payload['TIMELINE']=[]
            if mode=='single': payload['TRANSACTION']=payload['TRANSACTION'][:1]
            if mode=='zero': payload['TRANSACTION']=[{**r,'vol':0} for r in payload['TRANSACTION']]
            if mode=='day': payload['DAY_reference']=[]
            item,_=self.classify(row,receipt,payload,metadata)
            self.assertIn(reason,item['reasons'])

    def test_encoding_and_identity_metadata_are_not_relaxed(self):
        row,receipt,payload,metadata=source()
        payload['TRANSACTION'][0]={**payload['TRANSACTION'][0],'price':1.23456}
        item,values=self.classify(row,receipt,payload,metadata)
        self.assertIsNone(values)
        self.assertTrue(any(r.startswith('ENCODING_REVIEW') for r in item['reasons']))
        row,receipt,payload,metadata=source()
        metadata[0]['type']=5
        receipt['datasets']['TIMELINE']['flags']=['SOURCE_REVIEW']
        receipt['datasets']['TRANSACTION']['status']='CAP_REACHED'
        item,_=self.classify(row,receipt,payload,metadata)
        self.assertTrue({'METADATA_REQUIRES_REVIEW','SOURCE_REVIEW','TRANSACTION_BOUNDARY_UNVERIFIED'}<=set(item['reasons']))

    def test_query_scope_is_validated_before_access(self):
        db=MarketDB(fixture())
        for table,identity in [('day_k','SH600030'),('timeline',"SH';DROP")]:
            with self.assertRaises(ValueError): market.target_rows(db,table,identity)
        self.assertEqual(db.queries,[])

    def setup_build(self):
        case=fixture()
        db=MarketDB(case)
        scope={}
        sources={}
        for m,c,t in case['symbols']:
            identity=m+c
            kind='FUND' if t in (4,5) else 'EQUITY'
            row,receipt,payload,_=source(identity,kind,t)
            if identity not in market.SELECTED:
                receipt['datasets']['TRANSACTION']['flags']=['ALL_ZERO_VOLUME_REVIEW']
            else:
                values,_,_=convert(identity,t,payload,payload['TRANSACTION'])
                for table,rows in values.items(): db.targets[(table,identity)]=rows
            scope[identity]=row
            sources[identity]=(receipt,payload)
        return db,scope,sources

    def build(self,db,scope,sources,output):
        with patch.object(market,'verify_receipt',side_effect=lambda folder,plan,i,day:copy.deepcopy(sources[i])),patch.object(market,'ordered_pages',side_effect=lambda path,i,day,rows:rows):
            return market.build(db,Path('raw'),output,scope)

    def test_build_reuses_pilot_holds_anomalies_and_binds_files(self):
        db,scope,sources=self.setup_build()
        # An additional normal security is empty in the target and becomes a candidate.
        identity='SZ000002'
        row,receipt,payload,metadata=source(identity)
        scope[identity]=row
        sources[identity]=(receipt,payload)
        db.case['symbols'].append(('SZ','000002',1))
        with tempfile.TemporaryDirectory() as directory:
            output=Path(directory)
            result=self.build(db,scope,sources,output)
            self.assertEqual(result['dispositions'],{'CANDIDATE_NOT_AUTHORIZED':8,'HELD_REVIEW_REQUIRED':2})
            self.assertEqual(result['published_pilot_reusable_securities'],7)
            self.assertEqual(result['target_states']['EXACT_REUSABLE'],14)
            self.assertFalse(result['production_writes'])
            plan=json.loads((output/'plan.json').read_text())
            self.assertEqual(result['plan_sha256'],sha(canonical(plan)))
            self.assertEqual(plan['sessions_sha256'],sha((output/'sessions.jsonl').read_bytes()))
            for item in plan['candidates']:
                raw=(output/item['candidate_file']).read_bytes()
                self.assertEqual(sha(raw),item['candidate_file_sha256'])
                self.assertEqual(len(json.loads(gzip.decompress(raw))['transdata']),2)

    def test_changed_pilot_prevents_a_publishable_plan(self):
        db,scope,sources=self.setup_build()
        db.targets[('transdata',market.SELECTED[0])]=db.targets[('transdata',market.SELECTED[0])][:1]
        with tempfile.TemporaryDirectory() as directory:
            output=Path(directory)
            with self.assertRaisesRegex(ValueError,'pilot'): self.build(db,scope,sources,output)
            self.assertFalse((output/'plan.json').exists())

    def test_target_change_during_review_is_detected(self):
        db,scope,sources=self.setup_build()
        original=market.inventory
        calls=[]
        def inventory(reader):
            result=original(reader)
            calls.append(True)
            if len(calls)>1: result['timeline']['SH600030']+=1
            return result
        with tempfile.TemporaryDirectory() as directory,patch.object(market,'inventory',side_effect=inventory):
            with self.assertRaisesRegex(ValueError,'counts changed'): self.build(db,scope,sources,Path(directory))

    def test_unpinned_or_incomplete_capture_cannot_expand_scope(self):
        plan=dict(day=market.DAY,scope=[dict(market='SH',code='600030')])
        digest=sha(canonical(plan))
        report=dict(plan_sha256=digest,status='TDX_DETAIL_MARKET_DAY_STUDIED_NO_WRITES',
                    errors=[],completed_jobs=1,planned_jobs=1)
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            (root/'plan.json').write_bytes(canonical(plan))
            (root/'report.json').write_bytes(canonical(report))
            with self.assertRaises(ValueError): market.source_scope(root)
            with patch.object(market,'PLAN_SHA',digest):
                self.assertEqual(set(market.source_scope(root)),{'SH600030'})
                report['completed_jobs']=0
                (root/'report.json').write_bytes(canonical(report))
                with self.assertRaises(ValueError): market.source_scope(root)

    def test_source_integrity_failure_does_not_emit_plan(self):
        db,scope,sources=self.setup_build()
        with tempfile.TemporaryDirectory() as directory,patch.object(market,'verify_receipt',side_effect=ValueError('Saved source changed')):
            output=Path(directory)
            with self.assertRaisesRegex(ValueError,'Saved source changed'):
                market.build(db,Path('raw'),output,scope)
            self.assertFalse((output/'plan.json').exists())


if __name__=='__main__': unittest.main()
