import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import audit_hikyuu_detail_day_quality as quality
import audit_hikyuu_detail_oct26_quality as probe
from review_hikyuu_detail_mapping import canonical,sha


class Oct26Tests(unittest.TestCase):
    def fixture(self):
        day=dict(year=2026,month=10,day=26,open=10,high=10,low=10,close=10,vol=240,amount=240000)
        timeline=[dict(price=10,vol=1) for _ in range(240)]
        trans=[dict(time='09:30',price=10,vol=120,buyorsell=8),dict(time='15:00',price=10,vol=120,buyorsell=8)]
        receipt=dict(kind='EQUITY',files={'payload.json.gz':'x'},datasets={
            'TIMELINE':dict(flags=[],status='EXPECTED_240'),
            'TRANSACTION':dict(flags=[],status='EMPTY_END_OBSERVED')})
        return dict(kind='EQUITY',type=1),receipt,dict(DAY_reference=[day],TIMELINE=timeline,TRANSACTION=trans),trans

    def test_reference_date_is_explicit_and_default_unchanged(self):
        row,receipt,payload,trans=self.fixture()
        self.assertIn('DAY_REFERENCE_WRONG_DATE',quality.analyze(trans,payload['DAY_reference'],'EQUITY',1,True)['flags'])
        self.assertNotIn('DAY_REFERENCE_WRONG_DATE',quality.analyze(trans,payload['DAY_reference'],'EQUITY',1,True,reference_day=(2026,10,26))['flags'])

    def test_ready_is_not_authorized_or_target_checked(self):
        row,receipt,payload,trans=self.fixture()
        results=probe.analyze_session('SH600030',row,receipt,payload,trans)
        self.assertTrue(all(r['review_state']=='READY_FOR_TARGET_RECHECK' for r in results))
        self.assertTrue(all(not r['publication_authorized'] and not r['metadata_checked'] and not r['encoding_checked'] and not r['target_checked'] for r in results))

    def test_source_holds_both_datasets_when_one_is_empty(self):
        row,receipt,payload,trans=self.fixture()
        payload['TRANSACTION']=[]
        receipt['datasets']['TRANSACTION']['status']='EMPTY'
        results=probe.analyze_session('SH600030',row,receipt,payload,[])
        self.assertTrue(all(r['review_state']=='HELD_UNRESOLVED' for r in results))
        self.assertTrue(all('EMPTY_SOURCE_NOT_CLASSIFIED' in r['session_holds'] for r in results))

    def test_large_and_positive_outside_rows_remain_held(self):
        row,receipt,payload,trans=self.fixture()
        trans[0]['vol']=2**31
        trans[0]['price']=20
        results=probe.analyze_session('SH600030',row,receipt,payload,trans)
        self.assertIn('LARGE_QUANTITY',results[1]['review_blockers'])
        self.assertIn('POSITIVE_QUANTITY_PRICE_OUTSIDE',results[1]['review_blockers'])

    def test_malformed_reference_is_held_without_aborting_other_sessions(self):
        row,receipt,payload,trans=self.fixture()
        del payload['DAY_reference'][0]['low']
        results=probe.analyze_session('SH600030',row,receipt,payload,trans)
        self.assertTrue(all('REFERENCE_NOT_COMPARABLE' in r['review_blockers'] for r in results))

    def test_plan_binding_rejects_wrong_date_or_tampering(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            plan=dict(day=20261026,scope=[])
            digest=sha(canonical(plan))
            (root/'plan.json').write_bytes(canonical(plan))
            report=dict(plan_sha256=digest,status='TDX_DETAIL_MARKET_DAY_STUDIED_NO_WRITES',production_writes=False,errors=[],day=20261026,completed_jobs=8322,planned_jobs=8322)
            (root/'report.json').write_bytes(canonical(report))
            with patch.object(probe,'PLAN_SHA',digest):
                with self.assertRaisesRegex(ValueError,'scope differs'): probe.capture_scope(root)
                report['production_writes']=True
                (root/'report.json').write_bytes(canonical(report))
                with self.assertRaisesRegex(ValueError,'pinned completed'): probe.capture_scope(root)

    def test_full_scan_reports_hash_and_no_side_effects(self):
        row,receipt,payload,trans=self.fixture()
        scope={'SH600030':row}
        with tempfile.TemporaryDirectory() as folder,patch.object(probe,'capture_scope',return_value=scope),patch.object(probe,'verify_receipt',return_value=(receipt,payload)),patch.object(probe,'ordered_pages',return_value=trans):
            root=Path(folder)
            report=probe.run(root,root)
            self.assertEqual(report['screening_sha256'],sha((root/'screening.jsonl').read_bytes()))
            self.assertFalse(report['publication_authorized'])
            self.assertFalse(report['production_writes'])
            self.assertEqual(report['network_requests'],0)
            self.assertEqual(len((root/'screening.jsonl').read_text().splitlines()),2)


if __name__=='__main__': unittest.main()
