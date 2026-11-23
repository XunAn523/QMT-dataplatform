import unittest

from historical.hikyuu.ingest.copy_day_k_to_cold import EXPECTED_COLUMNS, validate_source, verify_copy


class CopyVerificationTests(unittest.TestCase):
    def test_source_identity_schema_and_key_checks(self):
        source = dict(uuid='first', engine='MergeTree', engine_full='MergeTree',
                      partition_key='market', sorting_key='market, code, date',
                      primary_key='market, code, date',
                      create_table_query='CREATE TABLE t SETTINGS index_granularity = 2048')
        cols = [dict(name=name, type=kind) for name, kind in EXPECTED_COLUMNS]
        validate_source(source, source, cols)
        with self.assertRaises(ValueError):
            validate_source(source, dict(source, uuid='different'), cols)
        with self.assertRaises(ValueError):
            validate_source(source, dict(source, primary_key='date'), cols)
        with self.assertRaises(ValueError):
            validate_source(source, source, cols[:-1])

    def test_accepts_equal_source_snapshot_and_cold_copy(self):
        fingerprint = [{'market': 'SH', 'rows': 5, 'city_sum': '123', 'sip_sum': '456'}]
        columns = [{'name': 'market', 'type': 'FixedString(2)'}]
        verify_copy(fingerprint, fingerprint, fingerprint, columns, columns, ['cold_hdd'])

    def test_rejects_drift_and_wrong_disk(self):
        original = [{'market': 'SH', 'rows': 5, 'city_sum': '123', 'sip_sum': '456'}]
        changed = [{'market': 'SH', 'rows': 5, 'city_sum': '124', 'sip_sum': '456'}]
        for before, after, copied, disk in [
            (original, changed, original, ['cold_hdd']),
            (original, original, changed, ['cold_hdd']),
            (original, original, original, ['default']),
        ]:
            with self.subTest(after=after, disk=disk):
                with self.assertRaises(ValueError):
                    verify_copy(before, after, copied, [], [], disk)


if __name__ == '__main__':
    unittest.main()
