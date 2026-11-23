"""Binary finance encoding and duplicate-preserving reconciliation checks."""
import hashlib
import struct
import unittest

from import_official_history_finance_file import (
    classify_target, encode_rows, source_signature,
)


class FinanceBinaryImportTests(unittest.TestCase):
    def test_rowbinary_keeps_raw_bytes_and_duplicate_rows(self):
        values = b'\x00\xff' * 65  # 130 bytes exercises multi-byte VarUInt.
        rows = [(20240331, 'SH600000', 20240403, values)] * 2
        payload = encode_rows(rows, 20240331)
        one = (b'\x02SH\x06600000' + struct.pack('<i', 20240403)
               + b'\x82\x01' + values + struct.pack('<i', 20240331))
        self.assertEqual(payload, one + one)
        signature = source_signature(rows, 20240331)
        self.assertEqual(signature[('SH', '600000', 20240403, 20240331,
                                    130, hashlib.sha256(values).hexdigest())], 2)

    def test_uncertain_attempt_cannot_send_again(self):
        expected = source_signature([(20240331, 'SH600000', 20240403, b'raw')], 20240331)
        with self.assertRaisesRegex(ValueError, 'Earlier send attempted'):
            classify_target(source_signature([], 20240331), expected, True)
        self.assertEqual(classify_target(expected, expected, True), 'ALREADY_PRESENT')


if __name__ == '__main__':
    unittest.main()
