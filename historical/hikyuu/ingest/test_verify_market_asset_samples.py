import unittest

from historical.hikyuu.ingest.verify_market_asset_samples import unit_evidence, validate_rehearsal


class AssetSampleTests(unittest.TestCase):
    def test_unit_fit_is_only_a_diagnostic_and_zero_is_recorded(self):
        raw = ('amount,volume,low,high\n'
               '10000,100,0.9,1.1\n'
               '100,100,0.9,1.1\n'
               '0,0,1,1\n').encode()
        self.assertEqual(unit_evidence(raw), dict(evaluated=2, zero_volume_or_amount=1,
                                                  shares_1=1, shares_100=1))

    def test_rehearsal_must_match_hash_rows_and_cleanup(self):
        proof = dict(status='SAMPLE_NO_RECOVER_ROUNDTRIP_PASSED', bundle_sha256='abc',
                     production_writes=False, scratch_removed=True, rows=241, rows_by_table={'min_k': 241})
        validate_rehearsal(proof, 'abc', 241)
        for invalid in (dict(proof, bundle_sha256='other'), dict(proof, scratch_removed=False),
                        dict(proof, production_writes=True), dict(proof, rows=240)):
            with self.assertRaises(ValueError):
                validate_rehearsal(invalid, 'abc', 241)


if __name__ == '__main__':
    unittest.main()
