"""Validate the upstream file catalogue before any historical-finance download."""
import unittest

from probe_official_history_finance_manifest import normalize_manifest_response, parse_manifest


class ManifestTests(unittest.TestCase):
    def test_pytdx_bytearray_response_is_normalized(self):
        raw=b'gpcw20240331.zip,0123456789abcdef0123456789abcdef,123\n'
        self.assertEqual(normalize_manifest_response(bytearray(raw)),raw)
        for invalid in (None, 'text', []):
            with self.assertRaises(ValueError): normalize_manifest_response(invalid)

    def test_crlf_and_sorted_dates(self):
        raw=(b'gpcw20240630.zip,0123456789abcdef0123456789abcdef,123\r\n'
             b'gpcw20240331.zip,ABCDEF0123456789ABCDEF0123456789,456\r\n')
        rows=parse_manifest(raw)
        self.assertEqual([r['file_date'] for r in rows],[20240331,20240630])
        self.assertEqual(rows[0]['md5'],'abcdef0123456789abcdef0123456789')
    def test_rejects_unexpected_or_duplicate_entries(self):
        for raw in (b'',b'../gpcw20240331.zip,0123456789abcdef0123456789abcdef,123',
                    b'gpcw20240230.zip,0123456789abcdef0123456789abcdef,123',
                    b'gpcw20240331.zip,0123456789abcdef0123456789abcdef,123\n'
                    b'gpcw20240331.zip,0123456789abcdef0123456789abcdef,123'):
            with self.assertRaises(ValueError): parse_manifest(raw)


if __name__=='__main__': unittest.main()
