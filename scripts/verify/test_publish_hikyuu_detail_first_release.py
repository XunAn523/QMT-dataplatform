import copy
import gzip
import json
from pathlib import Path
import tempfile
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import urllib.parse

import publish_hikyuu_detail_first_release as pub
from prepare_hikyuu_detail_first_release import inspect,SELECTED
from test_prepare_hikyuu_detail_first_release import fixture,FakeDB
from review_hikyuu_detail_mapping import canonical,sha


class PublisherTests(unittest.TestCase):
    def setup_units(self):
        case=fixture()
        db=FakeDB(case)
        plan,values=inspect(db,case)
        return db,pub.units_from(plan,values)

    def test_publish_and_replay_preserve_duplicate_records(self):
        db,units=self.setup_units()
        calls=[]
        def write(unit,query):
            calls.append(query)
            db.targets[(unit['table'],unit['identity'])]=copy.deepcopy(unit['rows'])
        with tempfile.TemporaryDirectory() as root:
            ledger=Path(root)
            report={}
            self.assertEqual(pub.publish(db,units,ledger,write,lambda:None,report),{'INSERTED':14})
            self.assertEqual(pub.publish(db,units,ledger,write,lambda:None,{}),{'REUSED':14})
            self.assertEqual(len(set(calls)),14)
            self.assertEqual(sum(len(v) for (t,i),v in db.targets.items() if t=='transdata'),14)
            self.assertTrue(report['production_writes'])

    def test_lost_ack_is_unknown_then_exact_unit_reused(self):
        db,units=self.setup_units()
        def lost(unit,query):
            db.targets[(unit['table'],unit['identity'])]=unit['rows']
            raise TimeoutError('Response lost')
        with tempfile.TemporaryDirectory() as root:
            report={}
            with self.assertRaises(TimeoutError): pub.publish(db,units,Path(root),lost,lambda:None,report)
            self.assertIsNone(report['production_writes'])
            self.assertEqual(pub.state(db,units[0],Path(root)),'REUSED')
            self.assertEqual(len(list(Path(root).glob('*/receipt.json'))),0)

    def test_pending_empty_and_partial_target_block_all_writes(self):
        for partial in (False,True):
            db,units=self.setup_units()
            with tempfile.TemporaryDirectory() as root:
                ledger=Path(root)
                unit=units[-1]
                if partial:
                    db.targets[(unit['table'],unit['identity'])]=unit['rows'][:1]
                else:
                    folder=ledger/(unit['table']+'_'+unit['identity'])
                    folder.mkdir()
                    (folder/'intent.json').write_bytes(canonical(dict(plan_sha256=pub.PLAN_SHA,candidate_sha256=unit['candidate_sha256'])))
                with self.assertRaises(ValueError):
                    pub.publish(db,units,ledger,lambda *_:self.fail('No INSERT allowed'),lambda:None,{})

    def test_changed_intent_rejected_even_when_target_exact(self):
        db,units=self.setup_units()
        unit=units[0]
        db.targets[(unit['table'],unit['identity'])]=unit['rows']
        with tempfile.TemporaryDirectory() as root:
            folder=Path(root)/(unit['table']+'_'+unit['identity'])
            folder.mkdir()
            (folder/'intent.json').write_bytes(canonical(dict(plan_sha256='changed',candidate_sha256=unit['candidate_sha256'])))
            with self.assertRaises(ValueError): pub.state(db,unit,Path(root))

    def test_target_change_after_prewrite_checks_is_not_overwritten(self):
        db,units=self.setup_units()
        def concurrent(): db.targets[(units[0]['table'],units[0]['identity'])]=units[0]['rows'][:1]
        with tempfile.TemporaryDirectory() as root:
            with self.assertRaises(ValueError):
                pub.publish(db,units,Path(root),lambda *_:self.fail('No overwrite'),concurrent,{})

    def test_unit_scope_and_candidate_changes_refused(self):
        case=fixture()
        plan,values=inspect(FakeDB(case),case)
        plan['units'][0]['identity']='SH501023'
        with self.assertRaises(ValueError): pub.units_from(plan,values)
        plan,_=inspect(FakeDB(case),case)
        plan['units'][0]['candidate_sha256']='changed'
        with self.assertRaises(ValueError): pub.units_from(plan,values)
        plan,_=inspect(FakeDB(case),case)
        plan['units'][-1]=plan['units'][0]
        with self.assertRaises(ValueError): pub.units_from(plan,values)

    def test_insert_is_sync_bounded_query_identified_and_no_retry(self):
        _,units=self.setup_units()
        calls=[]
        def fail(request,timeout):
            calls.append((request,timeout))
            raise TimeoutError('uncertain')
        with patch.object(pub.urllib.request,'build_opener',return_value=SimpleNamespace(open=fail)):
            with self.assertRaises(TimeoutError):
                pub.insert_unit(dict(url='http://127.0.0.1:8123',usr='admin',pwd='secret'),units[0],'fixed-query')
        self.assertEqual(len(calls),1)
        request,timeout=calls[0]
        query=urllib.parse.parse_qs(urllib.parse.urlsplit(request.full_url).query)
        self.assertEqual(query['async_insert'],['0'])
        self.assertEqual(query['query_id'],['fixed-query'])
        self.assertTrue(request.data.startswith(b'INSERT INTO hku_data.timeline FORMAT JSONEachRow\n'))
        self.assertNotIn('secret',request.full_url)
        self.assertEqual(timeout,90)

    def test_write_rejects_wrong_day_or_modified_rows_before_http(self):
        _,units=self.setup_units()
        for field,value in [('date',0),('price',1)]:
            unit=copy.deepcopy(units[0])
            unit['rows'][0][field]=value
            with self.assertRaises(ValueError): pub.insert_unit({},unit,'id')

    def test_competing_query_refused(self):
        with self.assertRaises(ValueError): pub.assert_idle(SimpleNamespace(rows=lambda sql:[{'query_id':'other'}]))
        pub.assert_idle(SimpleNamespace(rows=lambda sql:[]))

    def test_client_worker_date_only_and_no_shared_memory(self):
        compile(pub.CLIENT_WORKER,'client','exec')
        compile(pub.READER_WORKER,'reader','exec')
        self.assertNotIn('query_count',pub.CLIENT_WORKER)
        self.assertIn("usr=p['user']",pub.CLIENT_WORKER)
        self.assertIn('use_shm_server=False',pub.CLIENT_WORKER)

    def test_independent_client_price_expectations(self):
        case=dict(symbols=[('SH','510300',5),('SZ','000001',1)])
        order=[dict(identity=i,table='transdata',mapped_clock='10:00',raw=dict(price=11.44,vol=7,buyorsell=8)) for i in ('SH510300','SZ000001')]
        rows=pub.client_expected(order,case)
        self.assertEqual([r['price'] for r in rows],[1.144,11.44])
        self.assertEqual([r['direct'] for r in rows],[8,8])

    def test_plan_hash_artifacts_and_original_source_are_bound(self):
        case=fixture()
        plan,values=inspect(FakeDB(case),case)
        plan.update(code_sha256={},source_evidence={**case['evidence'],'source_directory':'pinned'},artifact_sha256={})
        case['evidence']=plan['source_evidence']
        order=[r for r in case['source_order'] if r['identity'] in SELECTED]
        with tempfile.TemporaryDirectory() as root:
            folder=Path(root)
            for name,content in [('candidates.json.gz',values),('source-order.json.gz',order)]:
                raw=gzip.compress(canonical(content))
                (folder/name).write_bytes(raw)
                plan['artifact_sha256'][name]=sha(raw)
            digest=sha(canonical(plan))
            (folder/'plan.json').write_bytes(canonical(plan))
            (folder/'report.json').write_bytes(canonical(dict(plan_sha256=digest)))
            with patch.object(pub,'PLAN_SHA',digest),patch.object(pub,'prepare',return_value=case):
                self.assertEqual(pub.load_plan(folder)[2],values)
                (folder/'candidates.json.gz').write_bytes(b'corrupt')
                with self.assertRaisesRegex(ValueError,'artifact changed'): pub.load_plan(folder)
            with self.assertRaisesRegex(ValueError,'reviewed'): pub.load_plan(folder)

    def test_isolated_rehearsal_uses_publisher_and_same_write_path(self):
        case=fixture()
        db=FakeDB(case)
        db.url,db.user,db.password='http://127.0.0.1:32123','probe','test'
        plan,values=inspect(db,case)
        calls=[]
        def write(auth,unit,query):
            self.assertEqual(auth['usr'],'probe')
            calls.append(query)
            db.targets[(unit['table'],unit['identity'])]=copy.deepcopy(unit['rows'])
        def isolated(selected):
            self.assertEqual(len(selected['symbols']),7)
            with tempfile.TemporaryDirectory() as root:
                result=selected['publish_probe'](db,values,Path(root))
                self.assertEqual(result['resume'],{'REUSED':1,'INSERTED':13})
                self.assertEqual(result['replay'],{'REUSED':14})
        with patch('probe_hikyuu_detail_isolated.main',side_effect=isolated),patch.object(pub,'insert_unit',side_effect=write):
            pub.rehearse(plan,case,values,[])
        self.assertEqual(len(calls),14)

    def test_normal_reader_uses_system_python_not_private_venv(self):
        captured=[]
        def run(command,**kwargs):
            captured.append(command)
            payload=json.loads(kwargs['input'])
            (Path(payload['out'])/'client.json').write_text('{}')
            return SimpleNamespace(returncode=0,stdout='',stderr='')
        with tempfile.TemporaryDirectory() as root,patch.dict(sys.modules,{'pwd':SimpleNamespace(getpwnam=lambda user:SimpleNamespace(pw_uid=1001,pw_gid=1001))}),patch.object(pub.os,'chown',create=True),patch.object(pub.subprocess,'run',side_effect=run):
            pub.child_check('chenhao',pub.READER_WORKER,{},Path(root),'reader',{'pwd':'test-secret'})
            pub.child_check('xuanling',pub.CLIENT_WORKER,{},Path(root),'sdk',{'pwd':'test-secret'})
        self.assertEqual(captured[0][6],'/usr/bin/python3')
        self.assertEqual(captured[0][7:9],['-I','-c'])
        self.assertIn('venv',captured[1][6])

    def test_reader_runs_without_site_packages_or_project_imports(self):
        _,units=self.setup_units()
        harness=r'''
import io,json,urllib.request
seen=[]
class FakeOpener:
    def open(self,request,timeout):
        seen.append(dict(sql=request.data.decode(),url=request.full_url,timeout=timeout))
        return io.BytesIO(b'{"price":11440,"vol":7}\n{"price":11440,"vol":7}\n')
urllib.request.build_opener=lambda *args:FakeOpener()
'''
        with tempfile.TemporaryDirectory() as folder:
            payload=dict(url='http://127.0.0.1:8123',user='reader',password='test-secret',out=folder,
                units=[dict(table=u['table'],identity=u['identity']) for u in units])
            code=harness+pub.READER_WORKER+"\nPath(p['out'],'requests.json').write_text(json.dumps(seen))\n"
            result=pub.subprocess.run([sys.executable,'-I','-S','-c',code],input=json.dumps(payload),
                capture_output=True,text=True,cwd=folder,timeout=15)
            self.assertEqual(result.returncode,0,result.stderr)
            rows=json.loads((Path(folder)/'client.json').read_text())
            self.assertEqual(len(rows),14)
            self.assertTrue(all(len(v)==2 and v[0]==v[1] for v in rows.values()))
            requests=json.loads((Path(folder)/'requests.json').read_text())
            for request,unit in zip(requests,units):
                expected=[]
                pub.read_target(SimpleNamespace(readonly=True,rows=lambda sql:expected.append(sql)),unit['table'],unit['identity'])
                self.assertEqual(request['sql'],expected[0]+' FORMAT JSONEachRow')
                self.assertEqual(urllib.parse.parse_qs(urllib.parse.urlsplit(request['url']).query)['readonly'],['1'])
            payload['units'][0]['identity']='SH501023'
            result=pub.subprocess.run([sys.executable,'-I','-S','-c',code],input=json.dumps(payload),
                capture_output=True,text=True,cwd=folder,timeout=15)
            self.assertNotEqual(result.returncode,0)
            self.assertIn('Unexpected read-only scope',result.stderr)


if __name__=='__main__': unittest.main()
