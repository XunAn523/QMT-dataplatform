import tempfile
import unittest
from pathlib import Path

from stage_reference_round2_sdk import stage, verify_overlay


class StageRound2Tests(unittest.TestCase):
    def make_source(self, root):
        for name, version, module in (('tdxhub-sdk', '0.5.1', 'tdxhub'),
                                      ('tenacity', '9.2.1', 'tenacity')):
            package=root/module
            package.mkdir()
            (package/'__init__.py').write_text('# test fixture\n', encoding='utf-8')
            info=root/(name.replace('-', '_')+'-'+version+'.dist-info')
            info.mkdir()
            (info/'METADATA').write_text(
                'Metadata-Version: 2.1\nName: '+name+'\nVersion: '+version+'\n', encoding='utf-8')

    def test_staging_is_content_addressed_and_detects_changes(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temp:
            root=Path(temp).resolve()
            source=root/'site'
            source.mkdir()
            self.make_source(source)
            result=stage(source, root/'overlays')
            path=Path(result['sdk_root'])
            self.assertEqual(verify_overlay(path),path)
            self.assertEqual(stage(source, root/'overlays')['sha256'], result['sha256'])
            (path/'tdxhub'/'__init__.py').write_text('changed', encoding='utf-8')
            with self.assertRaisesRegex(ValueError,'content changed'):
                verify_overlay(path)
            self.assertFalse(result['production_writes'])
            self.assertFalse(result['running_processes_changed'])

    def test_missing_dependency_is_rejected_before_staging(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temp:
            root=Path(temp).resolve()
            source=root/'site'
            source.mkdir()
            with self.assertRaisesRegex(ValueError,'source version'):
                stage(source, root/'overlays')
            self.assertFalse((root/'overlays').exists())


if __name__ == '__main__':
    unittest.main()
