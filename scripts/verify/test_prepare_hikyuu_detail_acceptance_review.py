from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import prepare_hikyuu_detail_acceptance_review as review
from review_hikyuu_detail_mapping import canonical,sha


def row(dataset='TRANSACTION'):
    return dict(identity='SH600030',kind='EQUITY',dataset=dataset,hold_reasons=[],counts={},
        unresolved_quality_flags=[],state='CANDIDATE_REQUIRES_FINAL_REVIEW',publication_authorized=False)


class AcceptanceTests(unittest.TestCase):
    def test_zero_quantity_annotation_does_not_waive_other_flags(self):
        value=row()
        value['counts']={'zero_quantity_price_outside':1}
        value['unresolved_quality_flags']=['DETAIL_PRICE_OUTSIDE_DAY_RANGE','RAW_VOLUME_SUM_DIFFERS_UNITS_UNCONFIRMED']
        result=review.decision(value)
        self.assertEqual(result['review_state'],'HELD_UNRESOLVED')
        self.assertEqual(result['review_blockers'],['RAW_VOLUME_SUM_DIFFERS_UNITS_UNCONFIRMED'])
        self.assertEqual(len(result['annotations']),1)

    def test_unknown_flag_holds_and_clear_candidate_is_not_publication(self):
        value=row()
        result=review.decision(value)
        self.assertEqual(result['review_state'],'READY_FOR_TARGET_RECHECK')
        self.assertFalse(result['publication_authorized'])
        self.assertTrue(result['target_recheck_required'])
        value['unresolved_quality_flags']=['NEW_UNKNOWN_FLAG']
        self.assertEqual(review.decision(value)['review_state'],'HELD_UNRESOLVED')

    def test_artifact_lists_and_hash_binding(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            raw=b'\n'.join(canonical(row(d)) for d in ('TIMELINE','TRANSACTION'))
            digest=sha(raw)
            (root/'inventory.jsonl').write_bytes(raw)
            (root/'report.json').write_bytes(canonical(dict(status='TDX_DETAIL_QUALITY_INVENTORY_PREPARED_NO_WRITES',
                output_sha256={'inventory.jsonl':digest},securities=1,day=20261023)))
            with patch.object(review,'INVENTORY_SHA',digest):
                result=review.run(root,root)
                self.assertEqual(result['groups']['EQUITY:TIMELINE']['READY_FOR_TARGET_RECHECK'],1)
                self.assertFalse(result['publication_authorized'])
                (root/'inventory.jsonl').write_bytes(raw+b' ')
                with self.assertRaises(ValueError): review.run(root,root)


if __name__=='__main__': unittest.main()
