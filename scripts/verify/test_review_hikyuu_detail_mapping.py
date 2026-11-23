import gzip
import json
from pathlib import Path
import tempfile
import unittest

from review_hikyuu_detail_mapping import diagnostics, extract, sha, verify_receipt


class MappingTests(unittest.TestCase):
    def test_source_extraction_does_not_execute_module(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'official.py'
            path.write_text('raise RuntimeError("must not execute")\ndef import_trans():\n    second = 2\n    price = 1000\n')
            item=extract(path)
            self.assertEqual(item['functions'][0]['name'],'import_trans')
            self.assertEqual(item['functions'][0]['interesting_lines'][0]['line'],3)

    def test_parser_class_methods_extracted(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'parser.py'
            path.write_text('class Parser:\n    def parseResponse(self):\n        price = 1 / 100\n')
            self.assertEqual(extract(path,True)['functions'][0]['name'],'parseResponse')

    def test_ratio_is_diagnostic_raw_values_unchanged(self):
        payload={'DAY_reference':[dict(low=1,high=2)],'TIMELINE':[dict(price=10)],
                 'TRANSACTION':[dict(price=20,time='15:00')]*21}
        result=diagnostics(payload)
        self.assertEqual(result['TRANSACTION']['raw_max_over_day_high'],10)
        self.assertEqual(result['TRANSACTION']['max_records_same_time'],21)
        self.assertEqual(payload['TRANSACTION'][0]['price'],20)

    def test_no_day_does_not_invent_unit_conversion(self):
        result=diagnostics({'DAY_reference':[],'TIMELINE':[],'TRANSACTION':[]})
        self.assertNotIn('raw_max_over_day_high',result['TRANSACTION'])

    def test_hash_and_identity_verification(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            payload={'DAY_reference':[],'TIMELINE':[],'TRANSACTION':[]}
            files={'payload.json.gz':gzip.compress(json.dumps(payload).encode()),'requests.jsonl.gz':gzip.compress(b'')}
            for name,raw in files.items():
                (root/name).write_bytes(raw)
            receipt=dict(plan_sha256='plan',identity='SZ160105',day=20261023,day_reference=[],
                         datasets={k:dict(shape=dict(rows=0)) for k in ('TIMELINE','TRANSACTION')},
                         files={k:sha(v) for k,v in files.items()})
            (root/'receipt.json').write_text(json.dumps(receipt))
            self.assertEqual(verify_receipt(root,'plan','SZ160105',20261023)[1],payload)
            with self.assertRaisesRegex(ValueError,'identity'):
                verify_receipt(root,'plan','SH501023',20261023)
            (root/'requests.jsonl.gz').write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError,'changed'):
                verify_receipt(root,'plan','SZ160105',20261023)


if __name__=='__main__':
    unittest.main()
