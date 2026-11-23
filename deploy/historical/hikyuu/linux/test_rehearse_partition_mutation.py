import importlib.util
import json
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch

spec=importlib.util.spec_from_file_location('partition_rehearsal',
    Path(__file__).with_name('rehearse_partition_mutation.py'))
module=importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class RehearsalTests(unittest.TestCase):
    def output(self, *, changed=5, other_markets=0):
        rows=[]
        for name in ('plain','scoped'):
            rows.extend([dict(phase=name+'_start',ms=1000),dict(phase=name+'_end',ms=2000),
                         dict(phase=name+'_check',changed=changed,other_values=0,other_markets=other_markets)])
        return '\n'.join(json.dumps(row) for row in rows)

    def test_verifies_both_results_and_preserves_other_markets(self):
        self.assertEqual(module.verify(self.output()),{'plain_seconds':1.0,'scoped_seconds':1.0})
        with self.assertRaises(ValueError): module.verify(self.output(changed=4))
        with self.assertRaises(ValueError): module.verify(self.output(other_markets=1))

    def test_only_scoped_queries_specify_market_partition(self):
        query=module.sql()
        self.assertEqual(query.count(" IN PARTITION 'SH'"),5)
        self.assertEqual(query.count(' SETTINGS mutations_sync=2'),10)
        self.assertNotIn('hku_data',query)

    def test_failed_scratch_command_includes_bounded_diagnostics(self):
        failure=subprocess.CalledProcessError(42,['docker'],output='scratch output',stderr='scratch error')
        with patch.object(module.subprocess,'run',side_effect=failure):
            with self.assertRaisesRegex(RuntimeError,'exit=42 stdout=scratch output stderr=scratch error'):
                module.docker('start','fake')


if __name__=='__main__': unittest.main()
