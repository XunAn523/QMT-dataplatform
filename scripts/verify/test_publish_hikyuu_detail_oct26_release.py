import gzip
import io
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch,MagicMock

import publish_hikyuu_detail_oct26_release as p


class Oct26PublisherTests(unittest.TestCase):
    def unit(self):
        row=dict(market='SH',code='600030',date=p.START+36000,price=1234,vol=2)
        rows=[row,row.copy()]
        return dict(table='timeline',identity='SH600030',rows=rows,candidate_sha256=p.sha(p.canonical(rows)))

    def test_lazy_candidates_recheck_file_each_iteration(self):
        unit=self.unit()
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            (root/'candidates').mkdir()
            name='candidates/timeline_SH600030.json.gz'
            raw=gzip.compress(p.canonical(unit['rows']))
            (root/name).write_bytes(raw)
            units=p.Units(root,{'units':[{**unit,'candidate_file':name,'candidate_file_sha256':p.sha(raw)}]})
            self.assertEqual(list(units),[unit])
            (root/name).write_bytes(raw+b'changed')
            with self.assertRaisesRegex(ValueError,'file changed'): list(units)

    def test_writer_is_exact_scope_synchronous_and_never_retries(self):
        unit=self.unit()
        auth=dict(url='http://127.0.0.1:8123',usr='a',pwd='secret')
        allowed={(unit['table'],unit['identity']):unit['candidate_sha256']}
        with patch.object(p.urllib.request,'build_opener') as opener:
            opener.return_value.open.side_effect=TimeoutError()
            with self.assertRaises(TimeoutError): p.insert(auth,unit,'fixed',allowed)
            self.assertEqual(opener.return_value.open.call_count,1)
            request=opener.return_value.open.call_args.args[0]
            self.assertEqual(request.data.decode().splitlines()[0],'INSERT INTO hku_data.timeline FORMAT JSONEachRow')
            self.assertEqual(len(request.data.decode().splitlines()),3)
            self.assertIn('async_insert=0',request.full_url)
        with patch.object(p.urllib.request,'build_opener') as opener:
            with self.assertRaises(ValueError): p.insert(auth,unit,'fixed',{})
            opener.assert_not_called()

    def test_reader_uses_oct26_window_and_preserves_duplicate_count(self):
        unit=self.unit()
        response=MagicMock()
        response.__enter__.return_value.read.return_value=('\n'.join(map(json.dumps,unit['rows']))).encode()
        payload=dict(url='http://127.0.0.1:8123',usr='x',pwd='y',units=[dict(table='timeline',identity='SH600030')])
        output=io.StringIO()
        with patch('sys.stdin',io.StringIO(json.dumps(payload))),patch('sys.stdout',output),patch('urllib.request.build_opener') as opener:
            opener.return_value.open.return_value=response
            exec(compile(p.SQL_READER,'reader','exec'),{})
            request=opener.return_value.open.call_args.args[0]
        self.assertIn(str(p.START),request.data.decode())
        self.assertIn(str(p.END),request.data.decode())
        self.assertNotIn('1792684800',request.data.decode())
        self.assertEqual(json.loads(output.getvalue()),{'timeline:SH600030':p.digest(unit['rows'])})
        self.assertNotEqual(p.digest(unit['rows']),p.digest(unit['rows'][:1]))

    def test_full_acceptance_checks_final_short_batch_and_conflicts(self):
        units=[self.unit()]
        with patch.object(p,'account_batch',return_value={'timeline:SH600030':p.digest(units[0]['rows'])}) as reader:
            self.assertTrue(p.full_acceptance({},units)['full_multiset_verified'])
            reader.assert_called_once()
        with patch.object(p,'account_batch',return_value={}):
            with self.assertRaises(ValueError): p.full_acceptance({},units)

    def test_protected_scope_detects_same_count_content_change(self):
        unit=self.unit()
        plan=dict(units=[],initial_inventory={'timeline':{'SH600030':2},'transdata':{}})
        with tempfile.TemporaryDirectory() as d,patch.object(p,'inventory_reader'),patch.object(p,'inventory',return_value=plan['initial_inventory']),patch.object(p,'target_rows',return_value=unit['rows']) as reader:
            p.protected(None,{},plan,Path(d))
            reader.return_value=[{**row,'price':999} for row in unit['rows']]
            with self.assertRaisesRegex(ValueError,'content changed'): p.protected(None,{},plan,Path(d))

    def test_previous_day_fingerprint_detects_change_and_missing_baseline(self):
        db=SimpleNamespace(rows=MagicMock(return_value=[dict(rows=1,hash_sum=2,hash_xor=3)]))
        with tempfile.TemporaryDirectory() as d,patch.object(p,'inventory_reader',return_value=db):
            root=Path(d)
            p.previous_day_fingerprint({},root)
            for call in db.rows.call_args_list:
                self.assertIn('1792684800',call.args[0])
                self.assertIn('1792771200',call.args[0])
            db.rows.return_value=[dict(rows=1,hash_sum=9,hash_xor=3)]
            with self.assertRaisesRegex(ValueError,'previously accepted|Previously accepted'): p.previous_day_fingerprint({},root)
        with tempfile.TemporaryDirectory() as d,patch.object(p,'inventory_reader',return_value=db):
            root=Path(d)
            (root/'timeline_SH600030').mkdir()
            (root/'timeline_SH600030'/'intent.json').write_text('{}')
            with self.assertRaisesRegex(ValueError,'Missing previous-day baseline'): p.previous_day_fingerprint({},root)

    def test_sdk_checks_oct26_source_not_other_table(self):
        row=dict(market='SH',code='600030',table='timeline',mode='date',date='2026-10-26 09:30:00',price=1.234,vol=2.0,direct=None)
        case=dict(evidence={'sample_units':[{'table':'timeline','identity':'SH600030'}]},symbols=[('SH','600030',1)],
                  client_expected=[row,{**row,'mode':'index'}])
        with patch.object(p,'prepare_case',return_value=case),patch.object(p,'target_rows',return_value=self.unit()['rows']),patch.object(p,'child_check',return_value=[row,{**row,'table':'transdata'}]) as child:
            result=p.sdk_sample(None,dict(url='http://localhost:8123',usr='x',pwd='y'),Path('.'),Path('.'),'final-sdk')
            self.assertEqual(result['client_rows'],1)
            self.assertEqual(child.call_args.args[2]['start'],202610260000)
            self.assertEqual(child.call_args.args[2]['end'],202610270000)

    def test_rehearsal_must_be_successful_for_same_fixed_plan(self):
        units=[dict(table='timeline',identity=f'SZ{i:06d}',state='EMPTY_CANDIDATE',blockers=[]) for i in range(6800)]
        plan=dict(day=20261026,units=units)
        plan_hash=p.sha(p.canonical(plan))
        report=dict(plan_sha256=plan_hash,status='TDX_DETAIL_OCT26_TARGETS_RECHECKED_NO_WRITES',production_writes=False,blocked_units=0)
        rehearsal=dict(status='TDX_DETAIL_CAPTURED_SAMPLE_ISOLATED_VERIFIED_NO_PRODUCTION_WRITES',production_writes=False,scratch_removed=True,
                       source_evidence=dict(plan_sha256='wrong',candidate_files_verified=6800),
                       publication_recovery_probe=dict(resumed={'REUSED':1,'INSERTED':17},replay={'REUSED':18},cross_account='CHENHAO_SQL_MULTISET_VERIFIED'),
                       checks={key:dict(source_multiset_verified=True,duplicates_preserved=True) for key in ('before_merge','after_merge')})
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            folder=root/'plan'
            rehearsal_folder=root/'rehearsal'
            folder.mkdir()
            rehearsal_folder.mkdir()
            (folder/'plan.json').write_bytes(p.canonical(plan))
            (folder/'report.json').write_bytes(p.canonical(report))
            (rehearsal_folder/'report.json').write_bytes(p.canonical(rehearsal))
            with patch.object(p,'PLAN_SHA',plan_hash):
                with self.assertRaisesRegex(ValueError,'rehearsal required'): p.load(folder,rehearsal_folder)


if __name__=='__main__': unittest.main()
