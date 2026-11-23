from types import SimpleNamespace
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import probe_hikyuu_detail_protocol_quantity as probe


class ProtocolTests(unittest.TestCase):
    def test_trace_preserves_values_and_records_exact_spans(self):
        def helper(buffer,pos): return int.from_bytes(buffer[pos:pos+4],'little'),pos+4
        module=SimpleNamespace(get_price=helper)
        body=b''.join(v.to_bytes(4,'little') for v in (100,2**32-4,2,99))
        def parser(instance,buffer):
            pos=0
            values=[]
            for _ in range(4):
                value,pos=module.get_price(buffer,pos)
                values.append(value)
            return [dict(price=values[0]/100,vol=values[1],buyorsell=values[2])]
        rows,traces=probe.trace_response(module,parser,None,body)
        self.assertEqual(rows[0]['vol'],4294967292)
        self.assertEqual(traces[0]['quantity_bytes']['hex'],'fcffffff')
        self.assertEqual(traces[0]['minus_2_pow_32_hypothesis'],-4)
        self.assertEqual(traces[0]['discarded_field_bytes']['value'],99)
        self.assertIs(module.get_price,helper)

    def test_helper_restored_on_exception_and_field_count_checked(self):
        helper=lambda b,p:(1,p+1)
        module=SimpleNamespace(get_price=helper)
        def fail(instance,body):
            module.get_price(body,0)
            raise RuntimeError('decode failed')
        with self.assertRaises(RuntimeError): probe.trace_response(module,fail,None,b'abc')
        self.assertIs(module.get_price,helper)
        with self.assertRaisesRegex(ValueError,'field count'):
            probe.trace_response(module,lambda i,b:[{'vol':1}],None,b'abc')
        self.assertIs(module.get_price,helper)

    def test_direct_cli_help_requires_no_sdk_or_network(self):
        with tempfile.TemporaryDirectory() as folder:
            result=subprocess.run([sys.executable,str(Path(probe.__file__).resolve()),'--help'],
                                  cwd=folder,capture_output=True,text=True,timeout=30)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertIn('usage:',result.stdout)


if __name__=='__main__': unittest.main()
