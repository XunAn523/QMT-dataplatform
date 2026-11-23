import copy
import gzip
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import review_hikyuu_detail_residuals as review
from review_hikyuu_detail_mapping import canonical, sha


class ResidualTests(unittest.TestCase):
    def test_preserves_duplicates_neighbors_and_index_zero_rows(self):
        row=dict(identity='SH880005',kind='INDEX',dataset='TRANSACTION',
                 raw={'vol':0,'buyorsell':3},previous_raw={'price':1})
        other=dict(identity='BJ920799',kind='EQUITY',dataset='TRANSACTION',raw={'vol':0,'buyorsell':8})
        positive=dict(identity='SH510300',kind='FUND',dataset='TIMELINE',raw={'vol':1})
        rows=[row,row,other,positive]
        original=copy.deepcopy(rows)
        result=review.summarize(rows,[])
        self.assertEqual(result['residual_records'],[row,row,positive])
        self.assertEqual(result['pilot_outside_by_quantity']['BJ920799'],{'ZERO:direction=8':1})
        self.assertEqual(rows,original)
        self.assertFalse(result['source_quality_approved'])

    def test_amount_threshold_and_missing_reference_are_explicit(self):
        rows=[dict(identity='a',dataset='TIMELINE',ratios={'10000':'1.001'}),
              dict(identity='b',dataset='TRANSACTION',ratios={'100':'0.9989'}),
              dict(identity='c',dataset='TRANSACTION',status='UNUSABLE_DAY_AMOUNT')]
        result=review.summarize([],rows)
        self.assertEqual(result['index_amount_hypothesis_exceptions'],rows[1:])
        self.assertFalse(result['units_confirmed'])

    def test_pinned_inputs_rechecked_before_summary(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            inputs={'outside-records.jsonl.gz':gzip.compress(b''),
                    'index-quantity-hypotheses.json':b'[]'}
            hashes={k:sha(v) for k,v in inputs.items()}
            for name,data in inputs.items(): (root/name).write_bytes(data)
            (root/'report.json').write_bytes(canonical(dict(status='TDX_DETAIL_DIFFERENCES_LOCALIZED_NO_WRITES',output_sha256=hashes)))
            with patch.object(review,'PINNED',hashes):
                self.assertEqual(review.run(root)['network_requests'],0)
                (root/'index-quantity-hypotheses.json').write_bytes(b'[{}]')
                with self.assertRaisesRegex(ValueError,'changed'): review.run(root)


if __name__=='__main__': unittest.main()
