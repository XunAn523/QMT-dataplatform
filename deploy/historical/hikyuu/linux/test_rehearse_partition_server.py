import importlib.util
import io
from pathlib import Path
import sys
import tarfile
import unittest
from unittest.mock import patch

here=Path(__file__).parent
sys.path.insert(0,str(here))
spec=importlib.util.spec_from_file_location('partition_server',here/'rehearse_partition_server.py')
module=importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class ServerRehearsalTests(unittest.TestCase):
    def test_scratch_server_has_no_network_or_host_mounts(self):
        args=module.create_args('sha256:'+'a'*64,[2,3])
        self.assertEqual(args[args.index('--network')+1],'none')
        self.assertNotIn('--mount',args)
        self.assertNotIn('-v',args)
        self.assertEqual(args[-1],'sha256:'+'a'*64)

    def test_rejects_invalid_image_and_cpus(self):
        with self.assertRaises(ValueError): module.create_args('production:latest',[0])
        with self.assertRaises(ValueError): module.create_args('sha256:'+'a'*64,[])
        with self.assertRaises(ValueError): module.create_args('sha256:'+'a'*64,[-1])

    def test_reads_error_log_without_extracting_archive(self):
        def copy(_,stdout,**kwargs):
            with tarfile.open(fileobj=stdout,mode='w') as archive:
                payload=b'only scratch log'
                item=tarfile.TarInfo('clickhouse-server.err.log'); item.size=len(payload)
                archive.addfile(item,io.BytesIO(payload))
            return type('Result',(),{'returncode':0})()
        with patch.object(module.subprocess,'run',side_effect=copy):
            self.assertEqual(module.server_error_log('a'*64),'only scratch log')


if __name__=='__main__': unittest.main()
