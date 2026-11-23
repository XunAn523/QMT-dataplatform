import copy
from decimal import Decimal
import gzip
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import explain_hikyuu_detail_quality_differences as explain
from audit_hikyuu_detail_day_quality import analyze
from test_audit_hikyuu_detail_day_quality import daily,trades
from review_hikyuu_detail_mapping import canonical,sha


def write_pages(path,identity,pages):
    events=[dict(method='get_history_transaction_data',
        args=[{'SH':1,'SZ':0,'BJ':2}[identity[:2]],identity[2:],i*2000,2000,20261023],rows=rows)
        for i,rows in enumerate(pages+[[]])]
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_bytes(gzip.compress(b'\n'.join(canonical(e) for e in events)))


class LocalizationTests(unittest.TestCase):
    def test_exact_minutes_zero_volume_direction_and_context_preserved(self):
        rows=[dict(time=t,price=p,vol=v,buyorsell=d) for t,p,v,d in
              [('09:24',8,0,8),('09:25',8,2,0),('14:59',13,3,1),('15:00',11,1,8)]]
        original=copy.deepcopy(rows)
        prior=analyze(rows,daily(),'EQUITY',1,True)
        outside=[]
        result=explain.locate('SH600030','EQUITY',1,'TRANSACTION',
            [(0,i,4,r) for i,r in enumerate(rows)],daily()[0],prior,outside.append)
        stats=result['minute_quantity_statistics']
        self.assertEqual(stats['09:24']['outside_volume_ZERO'],1)
        self.assertEqual(stats['09:25']['outside_volume_POSITIVE'],1)
        self.assertEqual(stats['14:59']['outside_direction_1'],1)
        self.assertIsNone(outside[0]['previous_raw'])
        self.assertEqual(outside[1]['previous_raw'],rows[0])
        self.assertEqual(outside[1]['next_raw'],rows[2])
        self.assertEqual(rows,original)

    def test_index_amount_ratios_do_not_confirm_units_or_use_tiny_amounts(self):
        value=explain.index_quantity_hypotheses({'raw_volume_sum':'10'},{'amount':1000})
        self.assertEqual(value['ratios'],{'1':'0.01','100':'1','10000':'100'})
        self.assertFalse(value['units_confirmed'])
        for amount in (0,-1,1e-39):
            self.assertNotIn('ratios',explain.index_quantity_hypotheses({'raw_volume_sum':'10'},{'amount':amount}))

    def test_magnitude_bins_preserve_boundary_semantics(self):
        values=('0','.5','1','1.001','2','5','10','10.01')
        self.assertEqual([explain.magnitude(Decimal(v)) for v in values],
            ['ZERO','LE_1_STEP','LE_1_STEP','LE_2_STEPS','LE_2_STEPS','LE_5_STEPS','LE_10_STEPS','GT_10_STEPS'])

    def test_volume_bands_are_hypotheses_not_scaling(self):
        self.assertEqual(explain.ratio_band(None),'UNDEFINED')
        self.assertEqual(explain.ratio_band('1'),'EXACT_1')
        self.assertEqual(explain.ratio_band('1.0005'),'WITHIN_0_1_PERCENT_OF_1')
        self.assertEqual(explain.ratio_band('99.8'),'NEAR_100_HYPOTHESIS_ONLY')
        self.assertEqual(explain.ratio_band('0'),'OTHER')

    def test_page_locations_keep_duplicates_offsets_and_response_positions(self):
        a=dict(time='14:00',price=11,vol=1)
        b=dict(time='10:00',price=10,vol=1)
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'requests.gz'
            write_pages(path,'SH600030',[[a,a],[b]])
            result=explain.page_rows(path,'SH600030',[a,a,b])
            self.assertEqual(result,[(2000,0,1,b),(0,0,2,a),(0,1,2,a)])
            with self.assertRaises(ValueError): explain.page_rows(path,'SH600030',[a,b])
            with self.assertRaises(ValueError): explain.page_rows(path,'SZ600030',[a,a,b])

    def test_edge_denominators_and_every_bad_record_are_retained(self):
        rows=[dict(time='10:00',price=10,vol=1,buyorsell=8) for _ in range(20)]
        rows[0]['price']=13
        rows[10]['price']=8
        rows[-1]['price']=11
        prior=analyze(rows,daily(),'EQUITY',1,True)
        violations=[]
        result=explain.locate('SH600030','EQUITY',1,'TRANSACTION',
            [(0,i,20,r) for i,r in enumerate(rows)],daily()[0],prior,violations.append)
        self.assertEqual(result['outside_rows'],2)
        self.assertEqual(result['page_statistics']['0']['edge_rows'],10)
        self.assertEqual(result['page_statistics']['0']['edge_outside_rows'],1)
        self.assertEqual(len(violations),2)
        self.assertEqual(violations[1]['position_in_response'],10)

    def test_previous_arithmetic_must_reproduce(self):
        rows=trades()
        prior=analyze(rows,daily(),'EQUITY',1,True)
        prior['price_comparison']['outside_day_range_rows']=1
        with self.assertRaisesRegex(ValueError,'does not reproduce'):
            explain.locate('SH600030','EQUITY',1,'TRANSACTION',[(0,i,4,r) for i,r in enumerate(rows)],daily()[0],prior,lambda r:None)

    def test_fund_uses_same_verified_mapping_and_timeline_has_no_raw_clock(self):
        rows=[dict(price=130,vol=1),dict(price=110,vol=1)]
        prior=analyze(rows,daily(),'FUND',5)
        violations=[]
        result=explain.locate('SH510300','FUND',5,'TIMELINE',[(0,i,2,r) for i,r in enumerate(rows)],daily()[0],prior,violations.append)
        self.assertIsNone(violations[0]['source_minute'])
        self.assertEqual(violations[0]['display_price'],'13.0')
        self.assertEqual(result['time_statistics']['POSITIONAL_TIMELINE_NO_RAW_CLOCK']['rows'],2)
        self.assertEqual(result['minute_quantity_statistics']['NO_RAW_CLOCK']['outside_volume_POSITIVE'],1)

    def test_invalid_quality_hash_stops_before_sources(self):
        with tempfile.TemporaryDirectory() as folder,patch.object(explain,'source_scope',return_value={}):
            root=Path(folder)
            (root/'report.json').write_bytes(canonical(dict(status='TDX_DETAIL_DAY_CONSISTENCY_DIAGNOSED_NO_WRITES',source_plan_sha256=explain.PLAN_SHA,quality_detail_sha256='wrong')))
            (root/'quality.jsonl').write_text('')
            with self.assertRaisesRegex(ValueError,'pinned'): explain.run(root,root,root)

    def test_end_to_end_pilot_report_and_artifact_hashes(self):
        scope={i:dict(kind='EQUITY',type=1) for i in explain.SELECTED}
        audits=[]
        payload=dict(TIMELINE=[dict(price=10,vol=1)]*239+[dict(price=11,vol=1)],TRANSACTION=trades(),DAY_reference=daily())
        receipt=dict(files={'raw':'fixed'})
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            output=root/'out'
            output.mkdir()
            for identity in scope:
                write_pages(root/identity/'20261023/requests.jsonl.gz',identity,[trades()])
                audits.append(dict(identity=identity,kind='EQUITY',source_files=receipt['files'],reference=daily(),
                    previous_disposition='CANDIDATE_NOT_AUTHORIZED',datasets={
                        'TIMELINE':analyze(payload['TIMELINE'],daily(),'EQUITY',1),
                        'TRANSACTION':analyze(trades(),daily(),'EQUITY',1,True)}))
            raw=b'\n'.join(canonical(r) for r in audits)
            digest=sha(raw)
            (root/'quality.jsonl').write_bytes(raw)
            (root/'report.json').write_bytes(canonical(dict(status='TDX_DETAIL_DAY_CONSISTENCY_DIAGNOSED_NO_WRITES',source_plan_sha256=explain.PLAN_SHA,quality_detail_sha256=digest)))
            with patch.object(explain,'QUALITY_SHA',digest),patch.object(explain,'source_scope',return_value=scope),patch.object(explain,'verify_receipt',return_value=(receipt,payload)):
                result=explain.run(root,root,output)
            self.assertEqual(len(result['published_pilot']),7)
            self.assertEqual(result['source_securities_rechecked'],7)
            self.assertFalse(result['root_cause_proven'])
            self.assertEqual(result['network_requests'],0)
            for name,digest in result['output_sha256'].items(): self.assertEqual(sha((output/name).read_bytes()),digest)


if __name__=='__main__': unittest.main()
