from decimal import Decimal
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import replay_hikyuu_detail_protocol_quantity as replay
from review_hikyuu_detail_mapping import canonical,sha


BODY=bytes.fromhex('0100000000002b0201bcffffff1f0200')


class ReplayTests(unittest.TestCase):
    def test_observed_wire_examples_and_sign_bit(self):
        for wire,expected in [('bcffffff1f',4294967292),('b8ffffff1f',4294967288),
                              ('adf7ffff1f',4294966765),('41',-1),('42',-2)]:
            result=replay.integer(bytes.fromhex(wire),0)
            self.assertEqual(result['value'],expected)
            self.assertEqual(result['end'],len(bytes.fromhex(wire)))

    def test_full_record_and_malformed_bytes(self):
        rows,traces=replay.decode(BODY)
        self.assertEqual(rows,[dict(time='09:15',price=.01,vol=4294967292,buyorsell=2)])
        self.assertEqual(traces[0]['minus_2_pow_32_hypothesis'],-4)
        for body in (BODY[:-1],BODY+b'\0',b'\0'):
            with self.assertRaises(ValueError): replay.decode(body)

    def test_hypothesis_does_not_change_rows(self):
        rows=[{'vol':4294967292},{'vol':104}]
        result=replay.hypothesis(rows,Decimal(10000))
        self.assertEqual(result['hypothetical_signed_sum'],100)
        self.assertEqual(result['relative_amount_difference_percent'],'0')
        self.assertEqual(rows[0]['vol'],4294967292)

    def test_full_replay_checks_original_and_captured_trace(self):
        rows,traces=replay.decode(BODY)
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            output=root/'out'
            output.mkdir()
            captures=[]
            for repeat in (1,2):
                prefix=f'page_0_repeat_{repeat}'
                (root/(prefix+'.body.bin')).write_bytes(BODY)
                (root/(prefix+'.decoded.json')).write_bytes(canonical(dict(rows=rows,quantity_traces=traces)))
                captures.append(dict(offset=0,repeat=repeat,decoded_sha256=sha(canonical(rows))))
            (root/'report.json').write_bytes(canonical(dict(status='TDX_DETAIL_PROTOCOL_QUANTITY_CAPTURED_NO_WRITES',captures=captures)))
            with patch.object(replay,'BODY_HASHES',{0:sha(BODY)}),patch.object(replay,'verify_receipt',return_value=({},dict(DAY_reference=[{'amount':100}],TRANSACTION=rows))):
                result=replay.run(root,root,output)
                self.assertFalse(result['production_correction_authorized'])
                (root/'page_0_repeat_1.decoded.json').write_bytes(b'{}')
                with self.assertRaisesRegex(ValueError,'differs'): replay.run(root,root,output)


if __name__=='__main__': unittest.main()
