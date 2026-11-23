import unittest
import tempfile
from pathlib import Path
from unittest.mock import patch
import historical.hikyuu.ingest.terminal_minute_ack as module
from historical.hikyuu.ingest.terminal_minute_ack import create_ack, digest, validate_ack, write_ack


class AckTests(unittest.TestCase):
    def receipt(self):
        return dict(status='MINUTE_CHUNK_VERIFIED', bundle_sha256='a'*64, code='600519.SH',
                    start='20240301', end='20240306', source_rows=964, inserted_rows=723,
                    identical_rows=241, query_id='query')

    def test_matching_verified_ack_does_not_authorize_shared_cache_deletion(self):
        ack = create_ack(self.receipt())
        value = validate_ack(ack, 'a'*64, '600519.SH', '20240301', '20240306', 964)
        self.assertFalse(value['cache_cleanup_authorized'])

    def test_altered_identity_or_hash_never_validates(self):
        ack = create_ack(self.receipt())
        ack['data']['code'] = '000333.SZ'
        with self.assertRaisesRegex(ValueError, 'integrity'):
            validate_ack(ack, 'a'*64, '600519.SH', '20240301', '20240306', 964)
        ack['sha256'] = digest(ack['data'])
        with self.assertRaisesRegex(ValueError, 'identity'):
            validate_ack(ack, 'a'*64, '600519.SH', '20240301', '20240306', 964)

    def test_partial_or_empty_never_acknowledged(self):
        for values in (dict(source_rows=0), dict(identical_rows=240), dict(status='FAILED')):
            with self.assertRaises(ValueError):
                create_ack(dict(self.receipt(), **values))

    def test_atomic_publish_replay_and_conflicting_existing_ack(self):
        ack = create_ack(self.receipt())
        def emulate_atomic_link(source, target):
            with Path(target).open('xb') as stream:
                stream.write(Path(source).read_bytes())
        with tempfile.TemporaryDirectory() as folder, patch.object(module.os, 'link', side_effect=emulate_atomic_link):
            path = write_ack(Path(folder), ack)
            self.assertEqual(write_ack(Path(folder), ack), path)
            path.write_text('unexpected')
            with self.assertRaisesRegex(ValueError, 'differs'):
                write_ack(Path(folder), ack)
            self.assertEqual(path.read_text(), 'unexpected')


if __name__ == '__main__':
    unittest.main()
