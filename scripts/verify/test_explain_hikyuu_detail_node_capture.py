import copy
import gzip
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import explain_hikyuu_detail_node_capture as explain
from review_hikyuu_detail_mapping import canonical,sha
from test_audit_hikyuu_detail_day_quality import daily,trades
from test_explain_hikyuu_detail_quality_differences import write_pages


class CaptureExplanationTests(unittest.TestCase):
    def test_fields_include_added_removed_and_changed(self):
        self.assertEqual(explain.fields_before_after([{'a':1,'b':2}],[{'a':3,'c':4}]),
            {'a':{'original':1,'fresh':3},'b':{'original':2,'fresh':None},'c':{'original':None,'fresh':4}})

    def test_quantities_duplicates_positions_and_no_mutation(self):
        rows=[(0,0,2,dict(time='10:00',vol=100)),(0,1,2,dict(time='10:00',vol=100)),
              (2000,0,1,dict(time='09:30',vol=1))]
        original=copy.deepcopy(rows)
        result=explain.quantity_locations(rows)
        self.assertEqual(result['total'],'201')
        self.assertEqual(result['pages']['0']['total'],'200')
        self.assertEqual(len(result['top_records']),3)
        self.assertEqual(result['minutes']['10:00']['rows'],2)
        self.assertEqual(rows,original)
        with self.assertRaises(ValueError): explain.quantity_locations([(0,0,1,dict(time='10:00',vol=-1))])

    def test_full_artifact_read_and_tamper_rejection(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            output=root/'out'
            output.mkdir()
            records=[]
            payload={'DAY_reference':daily(),'TRANSACTION':trades()}
            for identity in ('SH000170','SZ399698'):
                target=root/'node_0'/(identity+'_1')
                target.mkdir(parents=True)
                write_pages(target/'requests.jsonl.gz',identity,[trades()])
                packed=gzip.compress(canonical(payload))
                (target/'payload.json.gz').write_bytes(packed)
                r=dict(identity=identity,host='a',status='CAPTURED',repeat=1,
                       payload_sha256=sha(packed),request_log_sha256=sha((target/'requests.jsonl.gz').read_bytes()))
                (target/'report.json').write_bytes(canonical(r))
                records.append(r)
            (root/'report.json').write_bytes(canonical(dict(status='TDX_DETAIL_RESIDUAL_NODES_INCOMPLETE_NO_WRITES',
                results=records,successful_nodes=['a'],parser_evidence={'modules':{}})))
            with patch.object(explain,'verify_receipt',return_value=({},payload)):
                result=explain.run(root,root,output)
                self.assertFalse(result['production_writes'])
                self.assertEqual(result['details']['SZ399698']['day_field_changes'],{})
                (root/'node_0/SH000170_1/payload.json.gz').write_bytes(b'bad')
                with self.assertRaisesRegex(ValueError,'hash changed'): explain.run(root,root,output)


if __name__=='__main__': unittest.main()
