import hashlib
import os
from pathlib import Path
import tempfile
import unittest

from historical.hikyuu.ingest.windows_cache_quarantine import CacheMissingBeforeMove, quarantine, delete_verified_quarantine


@unittest.skipUnless(os.name == 'nt', 'Windows exclusive handle test')
class QuarantineTests(unittest.TestCase):
    def fixture(self, root):
        source = root / '600519.DAT'
        source.write_bytes(b'confirmed cache')
        target = root / 'quarantine'
        target.mkdir()
        info = source.stat()
        expected = dict(bytes=info.st_size, mtime_ns=info.st_mtime_ns,
                        sha256=hashlib.sha256(source.read_bytes()).hexdigest())
        return source, target, expected

    def test_exact_file_is_reversibly_renamed_without_touching_neighbor(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root = Path(folder)
            source, target, expected = self.fixture(root)
            (root/'neighbor.DAT').write_bytes(b'leave')
            result = quarantine(source, target, expected)
            self.assertFalse(source.exists())
            self.assertEqual(Path(result['quarantine']).read_bytes(), b'confirmed cache')
            self.assertEqual((root/'neighbor.DAT').read_bytes(), b'leave')
            self.assertFalse(result['deleted'])

    def test_wrong_hash_keeps_source_untouched(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            source, target, expected = self.fixture(Path(folder))
            expected['sha256'] = '0'*64
            with self.assertRaisesRegex(ValueError, 'content changed'):
                quarantine(source, target, expected)
            self.assertTrue(source.exists())
            self.assertEqual(list(target.iterdir()), [])

    def test_missing_source_is_identified_before_any_rename(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            source, target, expected = self.fixture(Path(folder))
            source.unlink()
            with self.assertRaises(CacheMissingBeforeMove):
                quarantine(source, target, expected)
            self.assertEqual(list(target.iterdir()), [])

    def test_destination_is_predeclared_and_cannot_escape(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            source, target, expected = self.fixture(Path(folder))
            with self.assertRaisesRegex(ValueError, 'destination'):
                quarantine(source, target, expected, destination_name='../escape')
            self.assertTrue(source.exists())
            result = quarantine(source, target, expected, destination_name='fixed.quarantine')
            self.assertEqual(Path(result['quarantine']).name, 'fixed.quarantine')

    def test_quarantine_can_be_restored_without_overwriting_other_data(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            source, target, expected = self.fixture(Path(folder))
            result = quarantine(source, target, expected, destination_name='fixed.quarantine')
            backup = Path(result['quarantine'])
            restored = quarantine(backup, source.parent, expected, destination_name=source.name)
            self.assertEqual(Path(restored['quarantine']), source)
            self.assertEqual(source.read_bytes(), b'confirmed cache')

    def test_open_handle_prevents_rename(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            source, target, expected = self.fixture(Path(folder))
            with source.open('rb'):
                with self.assertRaises(OSError):
                    quarantine(source, target, expected)
            self.assertTrue(source.exists())

    def test_deletion_requires_exact_verified_quarantine(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            source, target, expected = self.fixture(Path(folder))
            result = quarantine(source, target, expected, destination_name='fixed.quarantine')
            path = Path(result['quarantine'])
            with self.assertRaisesRegex(ValueError, 'content changed'):
                delete_verified_quarantine(path, dict(expected, sha256='0'*64))
            self.assertTrue(path.exists())
            self.assertTrue(delete_verified_quarantine(path, expected)['deleted'])
            self.assertFalse(path.exists())


if __name__ == '__main__':
    unittest.main()
