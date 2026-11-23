import unittest
from historical.hikyuu.ingest.terminal_cache_ack import make_ack, validate_ack


class CacheAckTests(unittest.TestCase):
    def sample(self):
        snapshot = dict(status='CACHE_COVERAGE_INSPECTED_NO_DELETION', file_stable=True,
            ack_verified=True, cache_deleted=False, cached_rows=2, code='600519.SH', cache_path='D:/cache',
            file=dict(bytes=10, mtime_ns=123, sha256='b'*64))
        result = dict(all_match=True, missing=[], conflicts=[], encoding_losses=[], cached_rows=2,
                      target_table_uuid='uuid', months=[dict(cache_rows=2, identical_rows=2,
                                                              missing_rows=0, conflicting_rows=0)])
        return snapshot, result

    def test_ack_binds_exact_file_and_snapshot(self):
        snapshot, result = self.sample()
        ack = make_ack('a'*64, snapshot, result)
        self.assertEqual(validate_ack(ack, 'a'*64, '600519.SH')['cache_file']['sha256'], 'b'*64)
        ack['data']['rows'] = 3
        with self.assertRaises(ValueError):
            validate_ack(ack, 'a'*64, '600519.SH')

    def test_missing_conflicts_losses_or_stale_snapshot_block_ack(self):
        snapshot, result = self.sample()
        for change in (dict(missing=[1]), dict(conflicts=[1]), dict(encoding_losses=[1]), dict(cached_rows=1)):
            with self.assertRaises(ValueError):
                make_ack('a'*64, snapshot, dict(result, **change))
        with self.assertRaises(ValueError):
            make_ack('a'*64, dict(snapshot, file_stable=False), result)


if __name__ == '__main__':
    unittest.main()
