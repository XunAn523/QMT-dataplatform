import unittest
from historical.hikyuu.ingest.verify_and_publish_minute_chunk import check_rehearsal


class RehearsalTests(unittest.TestCase):
    def test_receipt_binds_bundle_rows_and_cleanup(self):
        valid = dict(status='CHUNK_NO_RECOVER_ROUNDTRIP_PASSED', bundle_sha256='hash',
                     production_writes=False, scratch_removed=True, rows=5, rows_by_table={'min_k': 5})
        check_rehearsal(valid, 'hash', 5)
        for changed in (dict(bundle_sha256='other'), dict(scratch_removed=False),
                        dict(rows_by_table={'min_k': 4}), dict(production_writes=True)):
            with self.assertRaises(ValueError):
                check_rehearsal(dict(valid, **changed), 'hash', 5)


if __name__ == '__main__':
    unittest.main()
