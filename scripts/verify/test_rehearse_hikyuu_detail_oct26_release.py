from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import rehearse_hikyuu_detail_oct26_release as p


class Oct26RecoveryTests(unittest.TestCase):
    def unit(self):
        row=dict(market='SH',code='600030',date=p.START+36000,price=1000,vol=1)
        rows=[row,row.copy()]
        return dict(table='timeline',identity='SH600030',rows=rows,candidate_sha256=p.sha(p.canonical(rows)))

    def test_lost_ack_resume_and_replay_keep_duplicates(self):
        unit=self.unit()
        actual=[]
        def lost(*_):
            actual.extend(unit['rows'])
            raise TimeoutError()
        with tempfile.TemporaryDirectory() as d,patch.object(p,'target_rows',side_effect=lambda *_:actual):
            ledger=Path(d)
            with self.assertRaises(TimeoutError): p.publish(None,[unit],ledger,lost)
            self.assertEqual(p.publish(None,[unit],ledger,lambda *_:self.fail('duplicate insert')),{'REUSED':1})
            self.assertEqual(len(actual),2)

    def test_partial_or_empty_with_intent_blocks(self):
        unit=self.unit()
        with tempfile.TemporaryDirectory() as d,patch.object(p,'target_rows',return_value=unit['rows'][:1]):
            with self.assertRaisesRegex(ValueError,'Partial'): p.publish(None,[unit],Path(d),lambda *_:self.fail())
        with tempfile.TemporaryDirectory() as d,patch.object(p,'target_rows',return_value=[]):
            with self.assertRaises(TimeoutError): p.publish(None,[unit],Path(d),lambda *_:(_ for _ in ()).throw(TimeoutError()))
            with self.assertRaisesRegex(ValueError,'previous intent'): p.publish(None,[unit],Path(d),lambda *_:self.fail())

    def test_wrong_date_or_non_scratch_endpoint_rejected(self):
        unit=self.unit()
        allowed={(unit['table'],unit['identity']):unit['candidate_sha256']}
        with self.assertRaisesRegex(ValueError,'isolated'): p.write_scratch(dict(url='http://127.0.0.1:8123',usr='',pwd=''),unit,'x',allowed)
        unit['rows'][0]['date']=p.START-1
        unit['candidate_sha256']=p.sha(p.canonical(unit['rows']))
        with self.assertRaisesRegex(ValueError,'date'): p.validate_unit(unit)

    def test_client_expectations_use_original_values_and_fund_scaling(self):
        payload={'TIMELINE':[]}
        trades=[dict(time='10:01',price=11.44,vol=2,buyorsell=8)]
        rows=p.client_rows('SZ160105','transdata',4,payload,trades)
        self.assertEqual(len(rows),2)
        self.assertEqual({r['mode'] for r in rows},{'date','index'})
        self.assertEqual(rows[0]['date'],'2026-10-26 10:01:00')
        self.assertEqual(rows[0]['price'],1.144)
        self.assertEqual(rows[0]['direct'],8)


if __name__=='__main__': unittest.main()
