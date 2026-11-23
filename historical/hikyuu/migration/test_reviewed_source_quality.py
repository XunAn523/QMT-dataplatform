import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from prepare_first_daily_batch import convert
from reviewed_source_quality import STATUS, verify_reviewed_rows
import test_daily_range


class ReviewedQualityTests(unittest.TestCase):
    def setUp(self):
        self.row = dict(test_daily_range.RangeTests.source(), quality_status=STATUS,
                        run_id='reviewed_run', source_row_hash='a'*64)
        self.receipt = dict(status='BACKFILL_VERIFIED', run_id='reviewed_run',
            scope=dict(trade_date='20240308', symbols=['600000.SH'],
                       periods=['1d'], adjustments=['none']),
            audit=dict(status='PASS', ack_eligible=True))

    def verify(self, receipt=None, tamper=False):
        raw=json.dumps(receipt or self.receipt).encode()
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'reviewed_run.json'
            path.write_bytes(raw + (b' ' if tamper else b''))
            with patch('reviewed_source_quality.PINNED', {'reviewed_run':hashlib.sha256(raw).hexdigest()}):
                return verify_reviewed_rows([self.row],Path(directory))

    def test_review_keeps_values_and_source_status(self):
        original=copy.deepcopy(self.row)
        with self.assertRaises(ValueError): convert(self.row,'2024-03-08')
        approved,evidence=self.verify()
        self.assertEqual(convert(self.row,'2024-03-08',approved),
                         convert(dict(self.row,quality_status='valid'),'2024-03-08'))
        self.assertEqual(self.row,original)
        self.assertEqual(evidence[0]['quality_status'],STATUS)
        for field,value in [('source_row_hash','b'*64),('run_id','other')]:
            with self.assertRaises(ValueError):
                convert(dict(self.row,**{field:value}),'2024-03-08',approved)

    def test_tampered_receipt_and_unlisted_batch_rejected(self):
        with self.assertRaisesRegex(ValueError,'hash changed'): self.verify(tamper=True)
        with self.assertRaisesRegex(ValueError,'Unreviewed'):
            verify_reviewed_rows([self.row])

    def test_identity_and_audit_must_match(self):
        for field,value in [('trade_date','20240309'),('symbols',['600001.SH']),
                            ('periods',['5m']),('adjustments',['qfq'])]:
            receipt=copy.deepcopy(self.receipt);receipt['scope'][field]=value
            with self.assertRaisesRegex(ValueError,'identity/audit'): self.verify(receipt)
        receipt=copy.deepcopy(self.receipt);receipt['audit']['ack_eligible']=False
        with self.assertRaises(ValueError): self.verify(receipt)

    def test_other_quality_states_and_invalid_prices_still_rejected(self):
        approved,_=self.verify()
        for changes in [dict(quality_status='suspended'),dict(low='0'),dict(close='11')]:
            with self.assertRaises(ValueError):
                convert(dict(self.row,**changes),'2024-03-08',approved)
        self.assertEqual(verify_reviewed_rows([test_daily_range.RangeTests.source()]),(set(),[]))


if __name__=='__main__': unittest.main()
