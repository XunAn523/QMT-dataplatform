import hashlib
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile


ROOT = Path(__file__).resolve().parents[3]


class StagedReferenceReleaseTests(unittest.TestCase):
    def test_staged_package_wins_over_checkout_package(self):
        path=ROOT/'deploy/historical/hikyuu/stage_daily_release.py'
        spec=importlib.util.spec_from_file_location('daily_release_staging_package_fixture',path)
        module=importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        archive=io.BytesIO()
        with zipfile.ZipFile(archive,'w') as bundle:
            bundle.writestr('historical/__init__.py', '')
            bundle.writestr('historical/hikyuu/ingest/run_daily_market_capture.py', 'print("PINNED_ENTRY")\n')
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            root=Path(folder).resolve()
            checkout=root/'historical'
            checkout.mkdir()
            (checkout/'__init__.py').write_text('raise RuntimeError("checkout imported")\n')
            def git(args):
                if 'rev-parse' in args: return ('a'*40+'\n').encode()
                self.assertIn('historical/__init__.py',args)
                return archive.getvalue()
            with patch.object(module.subprocess,'check_output',side_effect=git):
                release=module.stage(root,'a'*40)
            result=subprocess.run([sys.executable,release['launcher'],'run_daily_market_capture'],
                                  cwd=root,capture_output=True,text=True)
            self.assertEqual(result.returncode,0,result.stderr)
            self.assertIn('PINNED_ENTRY',result.stdout)

    def test_migration_entry_runs_only_after_release_hash_verification(self):
        path=ROOT/'deploy/historical/hikyuu/stage_daily_release.py'
        spec=importlib.util.spec_from_file_location('daily_release_staging_fixture',path)
        module=importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            root=Path(folder)
            name='historical/hikyuu/migration/run_hikyuu_reference_daily.py'
            entry=root/'code'/name
            entry.parent.mkdir(parents=True)
            data=b'import sys\nprint("FIXTURE:", ",".join(sys.argv[1:]))\n'
            entry.write_bytes(data)
            package=root/'code'/'historical'/'__init__.py'
            package.write_bytes(b'')
            (root/'release.json').write_text(json.dumps(dict(
                repository=str(root), files={name:hashlib.sha256(data).hexdigest(),
                    'historical/__init__.py':hashlib.sha256(b'').hexdigest()})), encoding='utf-8')
            launcher=root/'run.py'
            launcher.write_text(module.LAUNCHER, encoding='utf-8')
            cmd=[sys.executable,str(launcher),'run_hikyuu_reference_daily','--help']
            good=subprocess.run(cmd,capture_output=True,text=True)
            self.assertEqual(good.returncode,0,good.stderr)
            self.assertIn('FIXTURE: --help',good.stdout)
            entry.write_bytes(data+b'# changed\n')
            bad=subprocess.run(cmd,capture_output=True,text=True)
            self.assertNotEqual(bad.returncode,0)
            self.assertIn('Release file differs',bad.stderr)


if __name__ == '__main__':
    unittest.main()
