from pathlib import Path
import tempfile
import subprocess
import sys
import unittest
from unittest.mock import patch

import probe_hikyuu_detail_residual_nodes as probe
from test_audit_hikyuu_detail_day_quality import daily, trades


class FakeAPI:
    def disconnect(self): pass
    def get_index_bars(self,*args): return daily()
    def get_history_minute_time_data(self,*args): return [{'price':11,'vol':1}]*240
    def get_history_transaction_data(self,market,code,offset,count,day): return trades() if offset==0 else []


class NodeTests(unittest.TestCase):
    def test_primary_import_in_isolated_child_outside_repository(self):
        directory=str(Path(probe.__file__).resolve().parent)
        code=('import sys; sys.path.insert(0,sys.argv[1]); '
              'from probe_hikyuu_detail_residual_nodes import primary_endpoint; '
              'host,port=primary_endpoint(); assert isinstance(host,str) and host; '
              'assert isinstance(port,int) and 0<port<65536; print("IMPORT_OK")')
        with tempfile.TemporaryDirectory() as folder:
            result=subprocess.run([sys.executable,'-I','-c',code,directory],cwd=folder,
                                  text=True,capture_output=True,timeout=30)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertIn('IMPORT_OK',result.stdout)

    def test_addresses_unique_and_bounded(self):
        choices=probe.endpoints(('a',1), [('name','a',2)]+[('name',str(i),3) for i in range(20)])
        self.assertEqual(len(choices),8)
        self.assertEqual(choices[0],('a',1))

    def test_changed_reference_stops(self):
        class Reader:
            calls=0
            def request(self,method,*args):
                if method=='get_index_bars':
                    self.calls+=1
                    return daily() if self.calls==1 else []
                return getattr(FakeAPI(),method)(*args)
        with self.assertRaisesRegex(ValueError,'changed'):
            probe.capture(Reader(),'SH000001','INDEX')

    def test_two_nodes_repeat_and_original_comparison(self):
        payload={'DAY_reference':daily(),'TIMELINE':[{'price':11,'vol':1}]*240,'TRANSACTION':trades()}
        with tempfile.TemporaryDirectory() as folder, \
             patch.object(probe,'SELECTED',('SH000001',)), \
             patch.object(probe,'source_scope',return_value={'SH000001':{'kind':'INDEX','type':2}}), \
             patch.object(probe,'verify_receipt',return_value=({},payload)), \
             patch('probe_hikyuu_detail_market_day.time.sleep'):
            result=probe.run(Path(folder),Path(folder),[('a',1),('b',2)],lambda h,p:FakeAPI())
            self.assertTrue(result['comparisons'][0]['all_four_equal'])
            self.assertTrue(result['comparisons'][0]['all_four_match_original'])
            self.assertFalse(result['production_writes'])
            self.assertEqual(len(result['results']),4)

    def test_unavailable_nodes_cannot_pass(self):
        def fail(h,p): raise ConnectionError('unavailable')
        with tempfile.TemporaryDirectory() as folder,patch.object(probe,'SELECTED',()),patch.object(probe,'source_scope',return_value={}):
            result=probe.run(Path(folder),Path(folder),[('a',1)],fail)
            self.assertIn('INCOMPLETE',result['status'])


if __name__=='__main__': unittest.main()
