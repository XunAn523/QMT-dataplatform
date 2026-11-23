import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest import run_daily_supplement_server as module


class SupplementServerTests(unittest.TestCase):
    def test_lease_is_removed_only_by_its_owner(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder, \
             patch.object(module,'MANIFEST_ROOT',Path(folder)):
            key='a'*64
            module.write_lease(key,dict(run_id='b'*32,expires_at=123))
            path=Path(folder)/('ready_'+key+'.json')
            self.assertEqual(json.loads(path.read_bytes())['run_id'],'b'*32)
            with self.assertRaisesRegex(ValueError,'ownership changed'):
                module.clear_lease(key,'c'*32)
            self.assertTrue(path.is_file())
            module.clear_lease(key,'b'*32)
            self.assertFalse(path.exists())


if __name__=='__main__':
    unittest.main()
