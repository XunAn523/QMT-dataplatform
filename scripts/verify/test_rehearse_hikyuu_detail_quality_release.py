import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch
import rehearse_hikyuu_detail_quality_release as p


class RecoveryTests(unittest.TestCase):
    def unit(self):
        row=dict(market='SH',code='600030',date=1792719000,price=1000,vol=1)
        rows=[row,row.copy()]
        return dict(table='timeline',identity='SH600030',rows=rows,candidate_sha256=p.sha(p.canonical(rows)))

    def test_lost_ack_resume_preserves_duplicates_without_second_insert(self):
        unit=self.unit()
        actual=[]
        def write(*_):
            actual.extend(unit['rows'])
            raise TimeoutError()
        with tempfile.TemporaryDirectory() as d, patch.object(p,'target_rows',side_effect=lambda *_:actual):
            ledger=Path(d)
            with self.assertRaises(TimeoutError): p.publish(None,[unit],ledger,write)
            self.assertEqual(p.publish(None,[unit],ledger,lambda *_:self.fail('duplicate write')),{'REUSED':1})
            self.assertEqual(len(actual),2)

    def test_partial_duplicate_multiplicity_blocks(self):
        unit=self.unit()
        with tempfile.TemporaryDirectory() as d, patch.object(p,'target_rows',return_value=unit['rows'][:1]):
            with self.assertRaisesRegex(ValueError,'Partial'): p.publish(None,[unit],Path(d),lambda *_:self.fail())

    def test_unknown_empty_intent_blocks(self):
        unit=self.unit()
        with tempfile.TemporaryDirectory() as d, patch.object(p,'target_rows',return_value=[]):
            with self.assertRaises(TimeoutError):
                p.publish(None,[unit],Path(d),lambda *_:(_ for _ in ()).throw(TimeoutError()))
            with self.assertRaisesRegex(ValueError,'previous intent'): p.publish(None,[unit],Path(d),lambda *_:self.fail())

    def test_wrong_scope_and_production_endpoint_rejected(self):
        unit=self.unit()
        allowed={(unit['table'],unit['identity']):unit['candidate_sha256']}
        with self.assertRaises(ValueError): p.write_scratch(dict(url='http://127.0.0.1:8123',usr='',pwd=''),unit,'x',allowed)
        unit['rows'][0]['price']=-1
        with self.assertRaises(ValueError): p.validate_unit(unit)

    def test_reader_is_standalone_valid_python(self):
        compile(p.READER,'reader','exec')


if __name__=='__main__': unittest.main()
