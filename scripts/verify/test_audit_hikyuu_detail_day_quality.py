import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import audit_hikyuu_detail_day_quality as quality
from review_hikyuu_detail_mapping import canonical,sha


def daily():
    return [dict(year=2026,month=10,day=23,open=10,high=12,low=9,close=11,vol=4,amount=4200)]


def trades():
    return [dict(time=t,price=p,vol=1,buyorsell=8) for t,p in [('09:30',10),('10:00',12),('11:00',9),('15:00',11)]]


class QualityTests(unittest.TestCase):
    def test_consistent_transactions_are_not_certification(self):
        rows=trades()
        original=copy.deepcopy(rows)
        result=quality.analyze(rows,daily(),'EQUITY',1,True)
        self.assertEqual(result['flags'],[])
        self.assertEqual(result['amount_diagnostic']['ratio_to_day_amount_assuming_100_units'],'1')
        self.assertFalse(result['completeness_certified'])
        self.assertFalse(result['volume_units_verified'])
        self.assertEqual(rows,original)

    def test_timeline_missing_extremes_is_not_a_price_error(self):
        rows=[dict(price=10,vol=0)]*239+[dict(price=11,vol=4)]
        result=quality.analyze(rows,daily(),'EQUITY',1)
        self.assertEqual(result['flags'],[])
        self.assertEqual(result['price_comparison']['observed_max_minus_high'],'-1')
        self.assertNotIn('extrema_within_one_detail_step',result['price_comparison'])
        self.assertTrue(result['amount_diagnostic']['minute_sampling_approximation'])

    def test_fund_uses_reviewed_price_mapping_not_volume_rescaling(self):
        rows=[{**r,'price':r['price']*10} for r in trades()]
        result=quality.analyze(rows,daily(),'FUND',5,True)
        self.assertEqual(result['flags'],[])
        self.assertEqual(result['raw_volume_sum'],'4')
        self.assertEqual(result['observed_max'],'12.0')

    def test_index_has_no_assumed_stock_turnover_formula(self):
        result=quality.analyze(trades(),daily(),'INDEX',2,True)
        self.assertNotIn('amount_diagnostic',result)

    def test_empty_missing_day_and_tiny_day_never_auto_pass(self):
        self.assertIn('SOURCE_EMPTY_NOT_CLASSIFIED',quality.analyze([],daily(),'EQUITY',1)['flags'])
        self.assertIn('DAY_REFERENCE_MISSING_OR_MULTIPLE',quality.analyze(trades(),[],'EQUITY',1,True)['flags'])
        ref=daily()
        ref[0]['vol']=5.877471754111438e-39
        result=quality.analyze(trades(),ref,'EQUITY',1,True)
        self.assertIn('TINY_DAY_QUANTITY_DECODER_REVIEW',result['flags'])
        self.assertNotIn('quantity_comparison',result)
        self.assertNotIn('amount_diagnostic',result)

    def test_duplicate_records_and_same_minute_candidates_preserved(self):
        rows=trades()
        rows.insert(1,copy.deepcopy(rows[0]))
        result=quality.analyze(rows,daily(),'EQUITY',1,True)
        self.assertEqual(result['identical_record_excess'],1)
        self.assertEqual(result['max_same_minute_rows'],2)
        self.assertEqual(result['raw_volume_sum'],'5')
        self.assertIn('RAW_VOLUME_SUM_DIFFERS_UNITS_UNCONFIRMED',result['flags'])

    def test_invalid_fields_order_and_price_range_are_reported(self):
        rows=trades()[::-1]
        self.assertIn('SOURCE_ORDER_NONMONOTONIC',quality.analyze(rows,daily(),'EQUITY',1,True)['flags'])
        rows[1]['price']=99
        self.assertIn('DETAIL_PRICE_OUTSIDE_DAY_RANGE',quality.analyze(rows,daily(),'EQUITY',1,True)['flags'])
        rows[1]['vol']=float('nan')
        self.assertIn('INVALID_DETAIL_FIELDS',quality.analyze(rows,daily(),'EQUITY',1,True)['flags'])
        ref=daily()
        ref[0]['day']=22
        self.assertIn('DAY_REFERENCE_WRONG_DATE',quality.analyze(trades(),ref,'EQUITY',1,True)['flags'])

    def test_review_binding_rejects_tampered_dispositions(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            raw=canonical(dict(identity='SH600030',disposition='HELD_REVIEW_REQUIRED'))+b'\n'
            (root/'sessions.jsonl').write_bytes(raw)
            plan=dict(sessions_sha256=sha(raw))
            digest=sha(canonical(plan))
            (root/'plan.json').write_bytes(canonical(plan))
            (root/'report.json').write_bytes(canonical(dict(plan_sha256=digest)))
            with patch.object(quality,'REVIEW_SHA',digest):
                self.assertEqual(quality.dispositions(root,{'SH600030':{}}),{'SH600030':'HELD_REVIEW_REQUIRED'})
                (root/'sessions.jsonl').write_bytes(raw+b' ')
                with self.assertRaises(ValueError): quality.dispositions(root,{'SH600030':{}})

    def test_full_audit_keeps_held_cases_and_hashes_detail(self):
        scope={'SH600030':dict(kind='EQUITY',type=1)}
        receipt=dict(kind='EQUITY',files={'raw':'sha'},datasets={k:dict(flags=['EXISTING_REVIEW'],status='EMPTY_END_OBSERVED') for k in ('TIMELINE','TRANSACTION')})
        payload=dict(TIMELINE=[dict(price=11,vol=0)]*240,TRANSACTION=trades(),DAY_reference=daily())
        with tempfile.TemporaryDirectory() as folder,patch.object(quality,'source_scope',return_value=scope),patch.object(quality,'dispositions',return_value={'SH600030':'HELD_REVIEW_REQUIRED'}),patch.object(quality,'verify_receipt',return_value=(receipt,payload)),patch.object(quality,'ordered_pages',return_value=trades()):
            root=Path(folder)
            result=quality.audit(root,root,root)
            self.assertEqual(result['network_requests'],0)
            self.assertFalse(result['source_quality_approved'])
            self.assertEqual(result['quality_detail_sha256'],sha((root/'quality.jsonl').read_bytes()))
            row=json.loads((root/'quality.jsonl').read_text())
            self.assertEqual(row['previous_disposition'],'HELD_REVIEW_REQUIRED')
            self.assertIn('EXISTING_REVIEW',row['datasets']['TRANSACTION']['flags'])


if __name__=='__main__': unittest.main()
