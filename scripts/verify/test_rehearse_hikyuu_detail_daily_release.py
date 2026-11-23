import gzip
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import rehearse_hikyuu_detail_daily_release as p


class DailyRecoveryTests(unittest.TestCase):
    def unit(self,day=20261027):
        row=dict(market='SH',code='600030',date=p.bounds(day)[0]+36000,price=1000,vol=1)
        rows=[row,row.copy()]
        return dict(table='timeline',identity='SH600030',rows=rows,candidate_sha256=p.sha(p.canonical(rows)))

    def test_lost_ack_resume_preserves_duplicates(self):
        unit=self.unit()
        actual=[]
        def lost(*_):
            actual.extend(unit['rows'])
            raise TimeoutError()
        with tempfile.TemporaryDirectory() as d,patch.object(p,'target_rows',side_effect=lambda *_:actual):
            ledger=Path(d)
            with self.assertRaises(TimeoutError): p.publish(None,[unit],ledger,lost,20261027,'a'*64)
            self.assertEqual(p.publish(None,[unit],ledger,lambda *_:self.fail('duplicate write'),20261027,'a'*64),{'REUSED':1})
            self.assertEqual(len(actual),2)
            with self.assertRaisesRegex(ValueError,'another candidate'):
                p.publish(None,[unit],ledger,lambda *_:self.fail(),20261027,'b'*64)

    def test_empty_intent_and_partial_are_held(self):
        unit=self.unit()
        with tempfile.TemporaryDirectory() as d,patch.object(p,'target_rows',return_value=unit['rows'][:1]):
            with self.assertRaisesRegex(ValueError,'Partial'): p.publish(None,[unit],Path(d),lambda *_:self.fail(),20261027,'a'*64)
        with tempfile.TemporaryDirectory() as d,patch.object(p,'target_rows',return_value=[]):
            with self.assertRaises(TimeoutError): p.publish(None,[unit],Path(d),lambda *_:(_ for _ in ()).throw(TimeoutError()),20261027,'a'*64)
            with self.assertRaisesRegex(ValueError,'previous intent'): p.publish(None,[unit],Path(d),lambda *_:self.fail(),20261027,'a'*64)

    def test_wrong_day_and_nonisolated_port_rejected(self):
        unit=self.unit()
        with self.assertRaisesRegex(ValueError,'date'): p.validate_unit(unit,20261026)
        allowed={(unit['table'],unit['identity']):unit['candidate_sha256']}
        with self.assertRaisesRegex(ValueError,'isolated'): p.write_scratch(dict(url='http://127.0.0.1:8123',usr='',pwd=''),unit,'x',allowed,20261027)

    def test_fund_client_expectations_are_day_specific(self):
        rows=p.client_rows('SZ160105','transdata',4,{'TIMELINE':[]},[dict(time='10:01',price=11.44,vol=2,buyorsell=8)],20261027)
        self.assertEqual(rows[0]['date'],'2026-10-27 10:01:00')
        self.assertEqual(rows[0]['price'],1.144)
        self.assertEqual(rows[0]['direct'],8)
        self.assertEqual({r['mode'] for r in rows},{'date','index'})

    def test_plan_bound_sample_is_reconstructed_and_keeps_other_dataset_empty(self):
        payload=dict(TIMELINE=[dict(price=10,vol=1)]*240,TRANSACTION=[])
        rows=p.encode('SH600030','timeline',payload,[],20261027)
        receipt=dict(files={'payload.json.gz':'x'})
        name='candidates/timeline_SH600030.json.gz'
        raw=gzip.compress(p.canonical(rows))
        item=dict(identity='SH600030',table='timeline',day=20261027,blockers=[],source_files=receipt['files'],
                  candidate_file=name,candidate_file_sha256=p.sha(raw),candidate_sha256=p.sha(p.canonical(rows)))
        plan=dict(day=20261027,source_plan_sha256='b'*64,source_directory='/unused',units=[item])
        digest=p.sha(p.canonical(plan))
        report=dict(plan_sha256=digest,day=20261027,status='TDX_DETAIL_DAILY_TARGETS_RECHECKED_NO_WRITES',
                    production_writes=False,blocked_units=0,units=1)
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            (root/'candidates').mkdir()
            (root/name).write_bytes(raw)
            (root/'plan.json').write_bytes(p.canonical(plan))
            (root/'report.json').write_bytes(p.canonical(report))
            with patch.object(p,'capture_scope',return_value={'SH600030':dict(kind='EQUITY',type=1)}), \
                 patch.object(p,'verify_receipt',return_value=(receipt,payload)),patch.object(p,'ordered_pages',return_value=[]):
                case=p.prepare_case(root,20261027,digest)
                self.assertEqual(case['query_start'],202610270000)
                self.assertEqual(case['query_end'],202610280000)
                self.assertEqual(len(case['expected']['timeline']),240)
                self.assertEqual(case['expected']['transdata'],[])
                self.assertEqual(len(case['client_expected']),480)
                with self.assertRaisesRegex(ValueError,'pinned clear'): p.prepare_case(root,20261026,digest)
                (root/name).write_bytes(raw+b'changed')
                with self.assertRaisesRegex(ValueError,'file changed'): p.prepare_case(root,20261027,digest)


if __name__=='__main__': unittest.main()
