"""Connection provisioning never overwrites config or writes database tables."""
import json
from pathlib import Path
import stat
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import initialize_hikyuu_clickhouse as target


class InitializeHikyuuClickhouseTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.config = self.root / 'clickhouse.json'
        self.auth = dict(url='http://127.0.0.1:8123', usr='hkyuu_admin', pwd='secret')
        self.watermarks = {market: 20261016 for market in ('BJ', 'SH', 'SZ')}

    def test_existing_config_never_reads_qmt_even_with_import_flag(self):
        self.config.write_text('existing-config', encoding='utf-8')
        with patch.object(target, 'CONFIG', self.config), \
                patch.object(target, 'load_auth', return_value=self.auth), \
                patch.object(target, 'MinuteDB') as db, \
                patch.object(target, 'market_watermark',
                             return_value=(self.watermarks, 20261016)), \
                patch.object(target.subprocess, 'check_output') as old_service:
            report = target.initialize(import_existing=True)
        self.assertFalse(report['configuration_created'])
        old_service.assert_not_called()
        db.assert_called_once_with(self.auth)
        self.assertEqual(self.config.read_text(), 'existing-config')

    def test_missing_config_requires_explicit_source(self):
        with patch.object(target, 'CONFIG', self.config), \
                patch.object(target.subprocess, 'check_output') as old_service:
            with self.assertRaisesRegex(ValueError, 'Initialize Hikyuu connection'):
                target.initialize()
        old_service.assert_not_called()

    def test_one_time_import_validates_database_before_creating_file(self):
        with patch.object(target, 'CONFIG', self.config), \
                patch.object(target.subprocess, 'check_output',
                             return_value=json.dumps(self.auth)), \
                patch.object(target, 'MinuteDB'), \
                patch.object(target, 'market_watermark', side_effect=ValueError('401')), \
                patch.object(target, 'create_config') as create:
            with self.assertRaisesRegex(ValueError, '401'):
                target.initialize(import_existing=True)
        create.assert_not_called()

    def test_explicit_file_source_does_not_query_service_and_is_read_back(self):
        source = self.root / 'approved.json'
        with patch.object(target, 'CONFIG', self.config), \
                patch.object(target, 'load_auth', return_value=self.auth) as load, \
                patch.object(target.subprocess, 'check_output') as old_service, \
                patch.object(target, 'MinuteDB'), \
                patch.object(target, 'market_watermark',
                             return_value=(self.watermarks, 20261016)), \
                patch.object(target, 'create_config') as create:
            report = target.initialize(source_config=source)
        self.assertTrue(report['configuration_created'])
        self.assertFalse(report['production_writes'])
        self.assertFalse(report['runtime_qmt_service_dependency'])
        old_service.assert_not_called()
        self.assertEqual(load.call_args_list[0].args, (source,))
        self.assertEqual(load.call_args_list[1].args, ())
        create.assert_called_once_with(self.auth)

    def test_atomic_publish_never_replaces_existing_file(self):
        self.config.write_text('keep-existing', encoding='utf-8')
        secure_directory = SimpleNamespace(st_uid=0, st_gid=0,
                                           st_mode=stat.S_IFDIR | 0o755)
        with patch.object(target, 'CONFIG', self.config), \
                patch.object(Path, 'lstat', return_value=secure_directory), \
                patch.object(target.os, 'link', side_effect=FileExistsError) as link:
            with self.assertRaises(FileExistsError):
                target.create_config(self.auth)
        self.assertEqual(link.call_args.args[1], self.config)
        self.assertEqual(self.config.read_text(), 'keep-existing')
        self.assertEqual(sorted(path.name for path in self.root.iterdir()),
                         ['clickhouse.json'])


if __name__ == '__main__':
    unittest.main()
