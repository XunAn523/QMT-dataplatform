from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

import prepare_hikyuu_detail_quality_targets as probe


class TargetTests(unittest.TestCase):
    def build_case(self,root,actual=None,valid=1):
        wanted=[dict(market='SH',code='600030',date=1792719000,price=1000,vol=1)]
        before={'timeline':{'SH600030':len(actual)} if actual else {},'transdata':{}}
        metadata={'SH600030':[dict(type=1,valid=valid,startDate=20200101,endDate=99999999)]}
        with patch.object(probe,'source_scope',return_value={'SH600030':{'type':1}}), \
             patch.object(probe,'schema',return_value={}), \
             patch.object(probe,'stock_metadata',return_value=metadata), \
             patch.object(probe,'inventory',return_value=before), \
             patch.object(probe,'target_rows',return_value=actual or []), \
             patch.object(probe,'verify_receipt',return_value=({'files':{}},{'TRANSACTION':[]})), \
             patch.object(probe,'ordered_pages',return_value=[]), \
             patch.object(probe,'convert',return_value=({'timeline':wanted,'transdata':[]},None,None)):
            return probe.build(SimpleNamespace(readonly=True),root,root,[dict(identity='SH600030',dataset='TIMELINE',counts={'rows':1},annotations=[])])

    def test_empty_target_produces_one_selected_unit_only(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            result=self.build_case(root)
            self.assertEqual(result['target_states'],{'EMPTY_CANDIDATE':1})
            self.assertEqual(result['new_rows_if_published'],1)
            self.assertEqual(len(list((root/'candidates').iterdir())),1)
            self.assertFalse(result['publication_authorized'])

    def test_existing_conflict_and_metadata_hold_are_not_publishable(self):
        with tempfile.TemporaryDirectory() as folder:
            result=self.build_case(Path(folder),[dict(market='SH',code='600030',date=1792719000,price=999,vol=1)],0)
            self.assertEqual(result['blocked_units'],1)
            self.assertEqual(result['new_rows_if_published'],0)
            self.assertIn('EXISTING_TARGET_CONFLICT',result['blocked_examples'][0]['blockers'])

    def test_exact_existing_is_reusable_and_write_connection_refused(self):
        with tempfile.TemporaryDirectory() as folder:
            result=self.build_case(Path(folder),[dict(market='SH',code='600030',date=1792719000,price=1000,vol=1)])
            self.assertEqual(result['target_states'],{'EXACT_REUSABLE':1})
            self.assertEqual(result['new_rows_if_published'],0)
        with self.assertRaisesRegex(ValueError,'Read-only'):
            probe.build(SimpleNamespace(readonly=False),Path('.'),Path('.'),[])


if __name__=='__main__': unittest.main()
