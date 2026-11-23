import copy
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import prepare_hikyuu_detail_quality_inventory as inv
from audit_hikyuu_detail_day_quality import analyze
from test_audit_hikyuu_detail_day_quality import daily,trades
from review_hikyuu_detail_mapping import canonical,sha


class InventoryTests(unittest.TestCase):
    def test_zero_quantity_and_positive_quantity_are_separate(self):
        rows=[{'price':8,'vol':0},{'price':13,'vol':2},{'price':10,'vol':2**31},{'price':10,'vol':-1}]
        original=copy.deepcopy(rows)
        flagged=[]
        counts=inv.scan(rows,daily(),1,flagged.append)
        self.assertEqual(counts['zero_quantity_price_outside'],1)
        self.assertEqual(counts['positive_quantity_price_outside'],1)
        self.assertEqual(counts['large_quantity'],1)
        self.assertEqual(counts['negative_quantity'],1)
        self.assertEqual(rows,original)

    def test_previous_holds_and_unresolved_flags_preserved(self):
        audit=dict(previous_disposition='CANDIDATE_NOT_AUTHORIZED',reference_comparable=True,flags=['UNITS_UNKNOWN'])
        result=inv.classify(audit,{})
        self.assertEqual(result['state'],'CANDIDATE_REQUIRES_FINAL_REVIEW')
        self.assertEqual(result['unresolved_quality_flags'],['UNITS_UNKNOWN'])
        self.assertFalse(result['publication_authorized'])
        audit['previous_disposition']='HELD_SOURCE_EMPTY'
        self.assertEqual(inv.classify(audit,{})['state'],'HELD_REVIEW_REQUIRED')

    def test_full_inventory_binds_sources_and_never_authorizes(self):
        payload=dict(DAY_reference=daily(),TIMELINE=trades(),TRANSACTION=trades())
        files={'fixed':'digest'}
        audit=dict(identity='SH600030',source_files=files,reference=daily(),previous_disposition='CANDIDATE_NOT_AUTHORIZED',
                   datasets={name:analyze(rows,daily(),'EQUITY',1,name=='TRANSACTION') for name,rows in payload.items() if name!='DAY_reference'})
        raw=canonical(audit)+b'\n'
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            (root/'quality.jsonl').write_bytes(raw)
            with patch.object(inv,'QUALITY_SHA',sha(raw)),patch.object(inv,'source_scope',return_value={'SH600030':{'kind':'EQUITY','type':1}}),patch.object(inv,'verify_receipt',return_value=({'files':files},payload)):
                result=inv.run(root,root,root)
                self.assertFalse(result['publication_authorized'])
                self.assertEqual(result['groups']['EQUITY:TRANSACTION']['rows'],4)
                (root/'quality.jsonl').write_bytes(raw+b' ')
                with self.assertRaisesRegex(ValueError,'differs'): inv.run(root,root,root)


if __name__=='__main__': unittest.main()
