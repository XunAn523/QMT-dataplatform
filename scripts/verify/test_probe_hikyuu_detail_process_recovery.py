import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from probe_hikyuu_detail_process_recovery import validate_endpoint,wait_marker,kill_owned,worker
from probe_hikyuu_detail_isolated import fixtures
from test_probe_hikyuu_detail_write_recovery import FakeDB


class ProcessTests(unittest.TestCase):
    def payload(self,root):
        values=fixtures()
        return dict(url='http://127.0.0.1:32123',user='probe',password='test-only',
                    lock=str(root/'publisher.lock'),work=str(root),stop_at=None,
                    units=[dict(table='timeline',rows=values['timeline'][:3]),
                           dict(table='transdata',rows=values['transdata'][:22])])

    def test_only_scratch_endpoint_allowed(self):
        payload=dict(url='http://127.0.0.1:32123',user='probe')
        validate_endpoint(payload)
        for url in ('http://127.0.0.1:8123','http://127.0.0.1:9000','http://server:32123',
                    'http://127.0.0.1:32123/?x=1','http://127.0.0.1:32123/other',
                    'http://user:pwd@127.0.0.1:32123'):
            with self.assertRaises(ValueError): validate_endpoint({**payload,'url':url})
        with self.assertRaises(ValueError): validate_endpoint({**payload,'user':'default'})

    def test_lock_busy_returns_before_connection_construction(self):
        def busy(*_): raise BlockingIOError()
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            out=io.StringIO()
            modules={'fcntl':SimpleNamespace(LOCK_EX=1,LOCK_NB=2,flock=busy),
                     'test_qmt_isolated':SimpleNamespace(Connection=lambda *args:self.fail('No DB construction'))}
            with patch.dict(sys.modules,modules),patch('sys.stdin',io.StringIO(json.dumps(self.payload(root)))),patch('sys.stdout',out):
                self.assertEqual(worker(),75)
            self.assertEqual(json.loads(out.getvalue())['database_requests_started'],False)

    def test_worker_reconciles_then_reuses_on_fake_endpoint(self):
        db=FakeDB()
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            modules={'fcntl':SimpleNamespace(LOCK_EX=1,LOCK_NB=2,flock=lambda *_:None),
                     'test_qmt_isolated':SimpleNamespace(Connection=lambda *args:db)}
            for expected in ({'INSERTED':2},{'REUSED':2}):
                out=io.StringIO()
                with patch.dict(sys.modules,modules),patch('sys.stdin',io.StringIO(json.dumps(self.payload(root)))),patch('sys.stdout',out):
                    self.assertEqual(worker(),0)
                self.assertEqual(json.loads(out.getvalue())['counts'],expected)
            self.assertEqual(db.inserts,2)

    def test_checkpoint_identity_and_early_exit_are_checked(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'marker.json'
            fake=SimpleNamespace(pid=42,poll=lambda:None)
            path.write_text(json.dumps(dict(pid=43,stage='expected')))
            with self.assertRaises(ValueError): wait_marker(fake,path,'expected')
            path.unlink()
            fake.poll=lambda:1
            with self.assertRaises(RuntimeError): wait_marker(fake,path,'expected')

    def test_marker_wait_has_a_deadline(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(TimeoutError):
                wait_marker(SimpleNamespace(pid=42,poll=lambda:None),Path(directory)/'absent','stage',timeout=0)

    def test_kills_only_the_owned_live_child_and_waits_for_exit(self):
        code="import json,os,sys,time; from pathlib import Path; Path(sys.argv[1]).write_text(json.dumps(dict(pid=os.getpid(),stage='READY'))); time.sleep(60)"
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'marker.json'
            child=subprocess.Popen([sys.executable,'-c',code,str(path)],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            try:
                wait_marker(child,path,'READY',timeout=10)
            finally:
                result=kill_owned(child)
            self.assertNotEqual(result,0)
            self.assertIsNotNone(child.poll())


if __name__=='__main__': unittest.main()
