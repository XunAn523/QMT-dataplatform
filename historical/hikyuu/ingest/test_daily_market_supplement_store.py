import tempfile
import os
from pathlib import Path
import unittest

from historical.hikyuu.ingest.daily_market_supplement_store import bind_index, persist


class SupplementStoreTests(unittest.TestCase):
    def test_replay_reuses_exact_artifact_and_never_replaces_changed_file(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            output = Path(folder) / 'output'
            path, digest = persist(output, 'supplement_', b'{"ok":true}')
            self.assertEqual(persist(output, 'supplement_', b'{"ok":true}'), (path,digest))
            path.write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError, 'artifact differs'):
                persist(output, 'supplement_', b'{"ok":true}')
            self.assertEqual(path.read_bytes(), b'changed')

    def test_invalid_prefix_and_empty_payload_are_rejected(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            with self.assertRaises(ValueError):
                persist(Path(folder), '../', b'x')
            with self.assertRaises(ValueError):
                persist(Path(folder), 'plan_', b'')

    def test_index_first_writer_wins_without_replacing_existing_evidence(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            output=Path(folder)/'output'
            path, original=bind_index(output,'a'*64,'b'*64,'2026-11-06','c'*64,'e'*64)
            second, winner=bind_index(output,'a'*64,'b'*64,'2026-11-06','d'*64,'e'*64)
            self.assertEqual((second,winner),(path,original))
            self.assertEqual(winner,'c'*64)
            path.write_text('{}',encoding='utf-8')
            with self.assertRaisesRegex(ValueError,'index identity differs'):
                bind_index(output,'a'*64,'b'*64,'2026-11-06','c'*64,'e'*64)

    @unittest.skipUnless(os.name == 'posix', 'POSIX directory permissions')
    def test_unreadable_existing_directory_is_rejected(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            with self.assertRaisesRegex(ValueError, 'not readable'):
                persist(Path(folder), 'supplement_', b'{}')


if __name__ == '__main__':
    unittest.main()
