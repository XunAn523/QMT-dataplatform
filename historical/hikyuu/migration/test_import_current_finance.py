"""Pinned official-finance receipts and single-send guards."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from import_current_finance import (OFFICIAL_SHA256, STOCK_SHA256,
                                    classify_target, load_market)


class CurrentFinanceImportTests(unittest.TestCase):
    def test_target_state_never_retries_uncertain_insert(self):
        expected=[{'market':'SZ','code':'000001','updated_date':20261014}]
        self.assertEqual(classify_target([],expected,False),'EMPTY')
        self.assertEqual(classify_target(expected,expected,True),'ALREADY_PRESENT')
        for actual,marker in (([],True),(expected,False),([{'market':'SZ'}],False)):
            with self.assertRaises(ValueError): classify_target(actual,expected,marker)

    def test_receipt_hash_and_candidate_partition(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            folder=root/'source'
            folder.mkdir()
            row={'market':'SZ','code':'000001','updated_date':20261014,'value':1.5}
            data=(json.dumps(row)+'\n').encode()
            (folder/'stkfinance-candidate.jsonl').write_bytes(data)
            (folder/'held-finance.jsonl').write_bytes(b'')
            digest=hashlib.sha256(data).hexdigest()
            empty=hashlib.sha256(b'').hexdigest()
            report=dict(status='OFFICIAL_CURRENT_FINANCE_CANDIDATE_ONLY',market='SZ',
                        official_module_sha256=OFFICIAL_SHA256,
                        stock_snapshot_sha256=STOCK_SHA256,report_directory=str(folder),
                        production_writes=False,target_rows_before=0,source_calls=1,
                        source_nonempty=1,source_records=1,candidate_rows=1,held_rows=0,
                        missing_stocks=0,candidate_sha256=digest,held_sha256=empty,
                        candidate_file=str(folder/'stkfinance-candidate.jsonl'),
                        held_file=str(folder/'held-finance.jsonl'))
            (folder/'report.json').write_text(json.dumps(report),encoding='utf-8')
            stocks=[{'market':'SZ','code':'000001','type':1,'valid':1}]
            columns=list(row)
            pins={'SZ':('source',1,1,digest,empty)}
            self.assertEqual(load_market('SZ',stocks,columns,root,pins),[row])
            (folder/'stkfinance-candidate.jsonl').write_bytes(data+b' ')
            with self.assertRaisesRegex(ValueError,'hash changed'):
                load_market('SZ',stocks,columns,root,pins)


if __name__=='__main__': unittest.main()
