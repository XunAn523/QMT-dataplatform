import gzip
import io
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch,MagicMock

import publish_hikyuu_detail_quality_release as p


class QualityPublisherTests(unittest.TestCase):
    def unit(self):
        r=dict(market='SH',code='600030',date=1792719000,price=1234,vol=2)
        rows=[r,r.copy()]
        return dict(table='timeline',identity='SH600030',rows=rows,candidate_sha256=p.sha(p.canonical(rows)))

    def test_lazy_candidates_recheck_file_each_iteration(self):
        u=self.unit()
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            (root/'candidates').mkdir()
            name='candidates/timeline_SH600030.json.gz'
            raw=gzip.compress(p.canonical(u['rows']))
            (root/name).write_bytes(raw)
            units=p.Units(root,{'units':[{**u,'candidate_file':name,'candidate_file_sha256':p.sha(raw)}]})
            self.assertEqual(list(units),[u])
            (root/name).write_bytes(raw+b'changed')
            with self.assertRaisesRegex(ValueError,'file changed'): list(units)

    def test_writer_exact_scope_and_no_network_retry(self):
        u=self.unit()
        auth=dict(url='http://127.0.0.1:8123',usr='a',pwd='secret')
        allowed={(u['table'],u['identity']):u['candidate_sha256']}
        with patch.object(p.urllib.request,'build_opener') as opener:
            opener.return_value.open.side_effect=TimeoutError()
            with self.assertRaises(TimeoutError): p.insert(auth,u,'fixed',allowed)
            self.assertEqual(opener.return_value.open.call_count,1)
            request=opener.return_value.open.call_args.args[0]
            self.assertEqual(request.data.decode().splitlines()[0],'INSERT INTO hku_data.timeline FORMAT JSONEachRow')
            self.assertEqual(len(request.data.decode().splitlines()),3)
            self.assertIn('async_insert=0',request.full_url)
        with patch.object(p.urllib.request,'build_opener') as opener:
            with self.assertRaises(ValueError): p.insert(auth,u,'fixed',{})
            opener.assert_not_called()

    def test_reader_digest_preserves_duplicate_multiplicity(self):
        u=self.unit()
        response=MagicMock()
        response.__enter__.return_value.read.return_value=('\n'.join(map(json.dumps,u['rows']))).encode()
        payload=dict(url='http://127.0.0.1:8123',usr='x',pwd='y',units=[dict(table='timeline',identity='SH600030')])
        output=io.StringIO()
        with patch('sys.stdin',io.StringIO(json.dumps(payload))),patch('sys.stdout',output),patch('urllib.request.build_opener') as opener:
            opener.return_value.open.return_value=response
            exec(compile(p.SQL_READER,'reader','exec'),{})
        self.assertEqual(json.loads(output.getvalue()),{'timeline:SH600030':p.digest(u['rows'])})
        self.assertNotEqual(p.digest(u['rows']),p.digest(u['rows'][:1]))

    def test_full_acceptance_checks_final_short_batch_and_conflicts(self):
        units=[self.unit()]
        with patch.object(p,'account_batch',return_value={'timeline:SH600030':p.digest(units[0]['rows'])}) as reader:
            self.assertTrue(p.full_acceptance({},units)['full_multiset_verified'])
            reader.assert_called_once()
        with patch.object(p,'account_batch',return_value={}):
            with self.assertRaises(ValueError): p.full_acceptance({},units)

    def test_protected_content_change_blocks_even_when_counts_match(self):
        u=self.unit()
        plan=dict(units=[],initial_inventory={'timeline':{'SH600030':2},'transdata':{}})
        with tempfile.TemporaryDirectory() as d,patch.object(p,'day_inventory',return_value=plan['initial_inventory']),patch.object(p,'target_rows',return_value=u['rows']) as reader:
            p.protected(None,plan,Path(d))
            reader.return_value=[{**r,'price':999} for r in u['rows']]
            with self.assertRaisesRegex(ValueError,'content changed'): p.protected(None,plan,Path(d))

    def test_unselected_new_identity_blocks(self):
        plan=dict(units=[],initial_inventory={'timeline':{},'transdata':{}})
        with tempfile.TemporaryDirectory() as d,patch.object(p,'day_inventory',return_value={'timeline':{'SH600030':1},'transdata':{}}):
            with self.assertRaisesRegex(ValueError,'Unselected'): p.protected(None,plan,Path(d))

    def test_inventory_uses_bounded_larger_read_cap(self):
        response=MagicMock()
        response.__enter__.return_value.read.return_value=b''
        db=SimpleNamespace(url='http://127.0.0.1:8123',user='x',password='y')
        with patch.object(p.urllib.request,'build_opener') as opener:
            opener.return_value.open.return_value=response
            self.assertEqual(p.day_inventory(db),{'timeline':{},'transdata':{}})
            self.assertEqual(opener.return_value.open.call_count,2)
            for call in opener.return_value.open.call_args_list:
                self.assertIn('max_rows_to_read=5000000',call.args[0].full_url)
                self.assertIn('readonly=1',call.args[0].full_url)
                self.assertIn('1792684800',call.args[0].data.decode())

    def test_sdk_checks_selected_tables_only_using_source_expectations(self):
        row=dict(market='SH',code='600030',table='timeline',mode='date',date='2026-10-23 09:30:00',price=1.234,vol=2.0,direct=None)
        case=dict(evidence={'sample_units':[{'table':'timeline','identity':'SH600030'}]},symbols=[('SH','600030',1)],
                  client_expected=[row,{**row,'mode':'index'}])
        with patch.object(p,'prepare_case',return_value=case),patch.object(p,'target_rows',return_value=self.unit()['rows']),patch.object(p,'child_check',return_value=[row,{**row,'table':'transdata'}]):
            result=p.sdk_sample(None,dict(url='http://localhost:8123',usr='x',pwd='y'),Path('.'),Path('.'),'final-sdk')
            self.assertEqual(result['client_rows'],1)
            self.assertEqual(result['query_mode'],'DATE')
        with patch.object(p,'prepare_case',return_value=case),patch.object(p,'target_rows',return_value=[]),patch.object(p,'child_check',return_value=[]):
            self.assertEqual(p.sdk_sample(None,dict(url='http://localhost:8123',usr='x',pwd='y'),Path('.'),Path('.'),'prewrite-sdk')['client_rows'],0)


if __name__=='__main__': unittest.main()
