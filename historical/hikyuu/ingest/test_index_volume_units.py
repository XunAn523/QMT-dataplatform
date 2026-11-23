import unittest

from historical.hikyuu.ingest.index_volume_units import normalized_index_minute
from historical.hikyuu.ingest.run_index_volume_trial import validate_evidence
from historical.hikyuu.ingest.compare_market_asset_overlap import SAMPLES


class IndexVolumeUnitTests(unittest.TestCase):
    def test_conversion_preserves_source_precision_and_does_not_mutate(self):
        source = [dict(volume=5756533000, open=882013)]
        result = normalized_index_minute('899050.BJ', source)
        self.assertEqual(result[0]['volume'], 57565330)
        self.assertEqual(result[0]['open'], source[0]['open'])
        self.assertEqual(source[0]['volume'], 5756533000)
        self.assertEqual(result[0]['volume'] * 100, source[0]['volume'])

    def test_rejects_non_trial_symbol_or_fractional_source_encoding(self):
        with self.assertRaises(ValueError):
            normalized_index_minute('510300.SH', [dict(volume=1000)])
        with self.assertRaises(ValueError):
            normalized_index_minute('000001.SH', [dict(volume=1001)])

    def test_evidence_requires_all_six_and_original_bundle_hashes(self):
        rows = [dict(code=code, day=day, bundle_sha256=digest, tdx_error=None,
                     tdx_volume='100', terminal_to_tdx=100.0, stored_to_tdx=1.0)
                for code, day, digest in SAMPLES if code != '510300.SH']
        report = dict(status='TDX_INDEX_COMPARISON_NO_WRITES', production_writes=False, samples=rows)
        validate_evidence(report)
        with self.assertRaises(ValueError):
            validate_evidence(dict(report, samples=rows[:-1]))
        rows[0]['bundle_sha256'] = 'changed'
        with self.assertRaises(ValueError):
            validate_evidence(report)


if __name__ == '__main__':
    unittest.main()
