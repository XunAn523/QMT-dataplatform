import gzip
import io
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch,MagicMock

import publish_hikyuu_detail_daily_release as p


class DailyPublisherTests(unittest.TestCase):
    def unit(self):
        row=dict(market='SH',code='600030',date=p.bounds(20261027)[0]+36000,price=1234,vol=2)
        rows=[row,row.copy()]
        return dict(table='timeline',identity='SH600030',rows=rows,candidate_sha256=p.sha(p.canonical(rows)))

    def test_lazy_candidates_recheck_hash_and_date(self):
        unit=self.unit()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            (root/'candidates').mkdir()
            name='candidates/timeline_SH600030.json.gz'
            raw=gzip.compress(p.canonical(unit['rows']))
            (root/name).write_bytes(raw)
            plan=dict(day=20261027,units=[{**unit,'candidate_file':name,'candidate_file_sha256':p.sha(raw)}])
            self.assertEqual(list(p.Units(root,plan)),[unit])
            plan['day']=20261026
            with self.assertRaisesRegex(ValueError,'date'): list(p.Units(root,plan))
            (root/name).write_bytes(raw+b'changed')
            with self.assertRaisesRegex(ValueError,'file changed'): list(p.Units(root,plan))

    def test_writer_exact_scope_and_no_network_retry(self):
        unit=self.unit()
        auth=dict(url='http://127.0.0.1:8123',usr='a',pwd='secret')
        allowed={(unit['table'],unit['identity']):unit['candidate_sha256']}
        with patch.object(p.urllib.request,'build_opener') as opener:
            opener.return_value.open.side_effect=TimeoutError()
            with self.assertRaises(TimeoutError): p.insert(auth,unit,'fixed',allowed,20261027)
            self.assertEqual(opener.return_value.open.call_count,1)
            request=opener.return_value.open.call_args.args[0]
            self.assertIn('async_insert=0',request.full_url)
            self.assertEqual(len(request.data.decode().splitlines()),3)
        with patch.object(p.urllib.request,'build_opener') as opener:
            with self.assertRaises(ValueError): p.insert(auth,unit,'fixed',{},20261027)
            opener.assert_not_called()

    def test_chenhao_reader_checks_date_and_duplicates(self):
        unit=self.unit()
        response=MagicMock()
        response.__enter__.return_value.read.return_value=('\n'.join(map(json.dumps,unit['rows']))).encode()
        payload=dict(url='http://127.0.0.1:8123',usr='x',pwd='y',units=[dict(table='timeline',identity='SH600030')])
        output=io.StringIO()
        with patch('sys.stdin',io.StringIO(json.dumps(payload))),patch('sys.stdout',output),patch('urllib.request.build_opener') as opener:
            opener.return_value.open.return_value=response
            exec(compile(p.sql_reader(20261027),'reader','exec'),{})
            request=opener.return_value.open.call_args.args[0]
        start,end=p.bounds(20261027)
        self.assertIn(str(start),request.data.decode())
        self.assertIn(str(end),request.data.decode())
        self.assertEqual(json.loads(output.getvalue()),{'timeline:SH600030':p.digest(unit['rows'])})
        self.assertNotEqual(p.digest(unit['rows']),p.digest(unit['rows'][:1]))

    def test_full_acceptance_includes_last_batch_and_holds_conflict(self):
        unit=self.unit()
        with patch.object(p,'account_batch',return_value={'timeline:SH600030':p.digest(unit['rows'])}) as reader:
            self.assertTrue(p.full_acceptance({},[unit],20261027)['full_multiset_verified'])
            reader.assert_called_once()
        with patch.object(p,'account_batch',return_value={}):
            with self.assertRaises(ValueError): p.full_acceptance({},[unit],20261027)

    def test_protected_old_target_change_is_detected(self):
        unit=self.unit()
        plan=dict(units=[],initial_inventory={'timeline':{'SH600030':2},'transdata':{}})
        with tempfile.TemporaryDirectory() as d,patch.object(p,'inventory_reader'),patch.object(p,'inventory',return_value=plan['initial_inventory']),patch.object(p,'target_rows',return_value=unit['rows']) as reader:
            p.protected(None,{},plan,Path(d),20261027,'a'*64)
            reader.return_value=[{**row,'price':999} for row in unit['rows']]
            with self.assertRaisesRegex(ValueError,'content changed'): p.protected(None,{},plan,Path(d),20261027,'a'*64)

    def test_previous_accepted_day_fingerprint_changes_block(self):
        db=SimpleNamespace(rows=MagicMock(return_value=[dict(rows=1,hash_sum=2,hash_xor=3)]))
        with tempfile.TemporaryDirectory() as d,patch.object(p,'inventory_reader',return_value=db):
            root=Path(d)
            p.previous_day_fingerprint({},root,20261027,'a'*64)
            self.assertEqual(db.rows.call_count,4)
            db.rows.return_value=[dict(rows=1,hash_sum=9,hash_xor=3)]
            with self.assertRaisesRegex(ValueError,'accepted details changed'): p.previous_day_fingerprint({},root,20261027,'a'*64)

    def test_sdk_uses_pinned_date_window(self):
        row=dict(market='SH',code='600030',table='timeline',mode='date',date='2026-10-27 09:30:00',price=1.234,vol=2.0,direct=None)
        case=dict(evidence={'sample_units':[{'table':'timeline','identity':'SH600030'}]},symbols=[('SH','600030',1)],
                  client_expected=[row,{**row,'mode':'index'}],query_start=202610270000,query_end=202610280000)
        with patch.object(p,'prepare_case',return_value=case),patch.object(p,'target_rows',return_value=self.unit()['rows']),patch.object(p,'child_check',return_value=[row]) as child:
            result=p.sdk_sample(None,dict(url='http://localhost:8123',usr='x',pwd='y'),Path('.'),Path('.'),'final-sdk',20261027,'a'*64)
            self.assertEqual(result['client_rows'],1)
            self.assertEqual(child.call_args.args[2]['start'],202610270000)
            self.assertEqual(child.call_args.args[2]['end'],202610280000)

    def test_load_reconstructs_source_and_rejects_wrong_rehearsal(self):
        day=20261027
        payload=dict(TIMELINE=[dict(price=10,vol=1)]*240,TRANSACTION=[dict(time='10:00',price=10,vol=2,buyorsell=8)])
        receipt=dict(files={'payload.json.gz':'x'})
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            folder=root/'plan'
            rehearsal=root/'rehearsal'
            (folder/'candidates').mkdir(parents=True)
            rehearsal.mkdir()
            items=[]
            for table in ('timeline','transdata'):
                rows=p.encode('SH600030',table,payload,payload['TRANSACTION'],day)
                packed=gzip.compress(p.canonical(rows))
                name='candidates/'+table+'_SH600030.json.gz'
                (folder/name).write_bytes(packed)
                items.append(dict(identity='SH600030',table=table,state='EMPTY_CANDIDATE',blockers=[],day=day,
                                  source_files=receipt['files'],candidate_file=name,candidate_file_sha256=p.sha(packed),
                                  candidate_sha256=p.sha(p.canonical(rows))))
            plan=dict(day=day,source_directory='/unused',source_plan_sha256='b'*64,units=items)
            digest=p.sha(p.canonical(plan))
            (folder/'plan.json').write_bytes(p.canonical(plan))
            (folder/'report.json').write_bytes(p.canonical(dict(plan_sha256=digest,day=day,status='TDX_DETAIL_DAILY_TARGETS_RECHECKED_NO_WRITES',production_writes=False,blocked_units=0)))
            result=dict(status='TDX_DETAIL_CAPTURED_SAMPLE_ISOLATED_VERIFIED_NO_PRODUCTION_WRITES',production_writes=False,scratch_removed=True,
                        source_evidence=dict(plan_sha256=digest,day=day,candidate_files_verified=2,sample_units=[dict(table=x,identity='SH600030') for x in ('timeline','transdata')]),
                        publication_recovery_probe=dict(plan_sha256=digest,sample_units=2,resumed={'REUSED':1,'INSERTED':1},replay={'REUSED':2},cross_account='CHENHAO_SQL_MULTISET_VERIFIED'),
                        checks={x:dict(source_multiset_verified=True,duplicates_preserved=True) for x in ('before_merge','after_merge')})
            (rehearsal/'report.json').write_bytes(p.canonical(result))
            with patch.object(p,'capture_scope',return_value={'SH600030':dict(kind='EQUITY',type=1)}),patch.object(p,'verify_receipt',return_value=(receipt,payload)),patch.object(p,'ordered_pages',return_value=payload['TRANSACTION']):
                loaded,units=p.load(folder,rehearsal,day,digest)
                self.assertEqual(len(list(units)),2)
                result['source_evidence']['day']=20261026
                (rehearsal/'report.json').write_bytes(p.canonical(result))
                with self.assertRaisesRegex(ValueError,'rehearsal'): p.load(folder,rehearsal,day,digest)


if __name__=='__main__': unittest.main()
