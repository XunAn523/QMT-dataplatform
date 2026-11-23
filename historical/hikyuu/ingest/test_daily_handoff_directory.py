import os
from pathlib import Path
import stat
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest.daily_handoff_directory import prepare_handoff


class HandoffValidationTests(unittest.TestCase):
    def test_invalid_plan_is_rejected(self):
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            with self.assertRaisesRegex(ValueError, 'plan identity'):
                prepare_handoff(Path(tmp), '../bad')

    @unittest.skipUnless(os.name == 'posix' and os.geteuid() == 0, 'Requires a POSIX root test process')
    def test_new_directory_is_owned_by_delivery_user_and_old_root_directory_is_preserved(self):
        with TemporaryDirectory() as tmp:
            os.chmod(tmp, 0o755)
            root = Path(tmp) / 'deliveries'
            root.mkdir(mode=0o750)
            os.chown(root, 65534, 65534)
            run = prepare_handoff(root, 'a' * 64)
            self.assertEqual((run.stat().st_uid, run.stat().st_gid), (65534, 65534))
            self.assertEqual(stat.S_IMODE(run.stat().st_mode), 0o750)
            def demote():
                os.setgroups([])
                os.setgid(65534)
                os.setuid(65534)
            self.assertEqual(subprocess.run(['/usr/bin/test', '-w', str(run)], preexec_fn=demote).returncode, 0)
            self.assertEqual(prepare_handoff(root, 'a' * 64), run)
            old = root / ('run_' + 'b' * 64)
            old.mkdir()
            with self.assertRaisesRegex(ValueError, 'operator review'):
                prepare_handoff(root, 'b' * 64)
            self.assertEqual(old.stat().st_uid, 0)

    @unittest.skipUnless(os.name == 'posix' and os.geteuid() == 0, 'Requires a POSIX root test process')
    def test_existing_symlink_is_rejected(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp) / 'deliveries'
            root.mkdir()
            os.chown(root, 65534, 65534)
            (root / ('run_' + 'a' * 64)).symlink_to(Path(tmp), target_is_directory=True)
            with self.assertRaisesRegex(ValueError, 'operator review'):
                prepare_handoff(root, 'a' * 64)

    def test_reference_is_not_published_when_handoff_is_unsafe(self):
        from historical.hikyuu.ingest import prepare_daily_market_plan as module
        fake_os = SimpleNamespace(name='posix', geteuid=lambda: 0)
        db = SimpleNamespace(rows=lambda _: [])
        plan = {'trade_day': '2026-11-12'}
        with patch.object(module, 'os', fake_os), patch.object(module, 'auth_and_db', return_value=(None, db)), \
             patch.object(module, 'build_plan', return_value=plan), patch.object(module, 'canonical', return_value=b'plan'), \
             patch.object(module, 'persist', return_value=(Path('plan.json'), 'a' * 64)), \
             patch.object(module, 'prepare_handoff', side_effect=ValueError('handoff unsafe')), \
             patch.object(module, '_save') as save, \
             patch('sys.argv', ['prepare', '--trade-day', '2026-11-12', '--publish-reference']):
            with self.assertRaisesRegex(ValueError, 'handoff unsafe'):
                module.main()
            save.assert_not_called()


if __name__ == '__main__':
    unittest.main()
