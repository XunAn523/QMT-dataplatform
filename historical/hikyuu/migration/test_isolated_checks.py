"""Offline regression checks for the isolated probe's acceptance gates."""
import unittest
import io
import tarfile
import xml.etree.ElementTree as ET
import subprocess
import tempfile
from pathlib import Path
from unittest.mock import patch

from test_qmt_isolated import Connection, compare_client, validate_candidate, save_container_diagnostics, archived_log_tail, scratch_pool_mount


class AcceptanceTests(unittest.TestCase):
    def test_scratch_scheduler_config_replaces_oversized_default(self):
        with tempfile.TemporaryDirectory() as folder:
            args = scratch_pool_mount(Path(folder))
            config = Path(folder) / 'scratch-pool.xml'
            root = ET.parse(config).getroot()
            setting = root.find('background_schedule_pool_size')
            self.assertEqual(root.tag, 'clickhouse')
            self.assertEqual(int(setting.text), 16)
            self.assertEqual(setting.attrib, {'replace': 'replace'})
            self.assertEqual(args[0], '--mount')
            self.assertIn('source=' + str(config.resolve()), args[1])
            self.assertTrue(args[1].endswith('/config.d/zz-probe-pool.xml,readonly'))

    def setUp(self):
        self.expected = {'day_k': [dict(market='SH', code='600000', date=1788451200,
            open=9430, high=9450, low=9260, close=9430, amount=712270967, volume=757660000)]}
        self.actual = [dict(table='day_k', market='SH', code='600000',
            datetime='2026-09-04 00:00:00', open=9.43, high=9.45, low=9.26,
            close=9.43, amount=71227.0967, volume=757660.0)]

    def test_exact_roundtrip(self):
        compare_client(self.expected, self.actual)

    def test_wrong_timezone_rejected(self):
        self.actual[0]['datetime'] = '2026-09-04 08:00:00'
        with self.assertRaises(ValueError): compare_client(self.expected, self.actual)

    def test_wrong_volume_scale_rejected(self):
        self.actual[0]['volume'] *= 100
        with self.assertRaises(ValueError): compare_client(self.expected, self.actual)

    def test_missing_rows_rejected(self):
        with self.assertRaises(ValueError): compare_client(self.expected, [])

    def test_tampered_candidate_rejected(self):
        with self.assertRaises(ValueError): validate_candidate('day_k', b'[]')

    def test_production_write_blocked_before_network(self):
        conn = Connection('http://localhost:8123', 'test', '', True)
        with patch('urllib.request.build_opener') as network:
            for sql in ('INSERT INTO hku_data.day_k VALUES (1)', 'CREATE DATABASE x', 'DROP DATABASE hku_data'):
                with self.assertRaises(ValueError): conn.query(sql)
            network.assert_not_called()

    def test_startup_evidence_preserves_stderr_and_redacts_secrets(self):
        response = subprocess.CompletedProcess([], 0, 'state test-secret', ' fatal thread creation')
        with tempfile.TemporaryDirectory() as folder, patch('subprocess.run', return_value=response) as run, patch('builtins.print'):
            report = save_container_diagnostics('a' * 64, Path(folder), ['test-secret', ''])
            self.assertTrue({'state', 'startup-log'} <= set(report))
            for entry in (report['state'], report['startup-log']):
                content = (Path(folder) / entry['file']).read_text()
                self.assertNotIn('test-secret', content)
                self.assertIn('fatal thread creation', content)
                self.assertIn('[REDACTED]', content)
            self.assertNotIn('Config.Env', str(run.call_args_list))

    def test_diagnostic_failure_does_not_prevent_cleanup_caller(self):
        with tempfile.TemporaryDirectory() as folder, patch('subprocess.run', side_effect=subprocess.TimeoutExpired('docker', 15)):
            report = save_container_diagnostics('a' * 64, Path(folder), [])
            self.assertEqual(report['state']['error'], 'TimeoutExpired')
            self.assertEqual(report['startup-log']['error'], 'TimeoutExpired')

    def test_exited_container_archive_log_is_bounded(self):
        stream = io.BytesIO()
        content = b'x' * 30000 + b'fatal startup evidence'
        with tarfile.open(fileobj=stream, mode='w') as archive:
            info = tarfile.TarInfo('clickhouse-server.err.log')
            info.size = len(content)
            archive.addfile(info, io.BytesIO(content))
        tail = archived_log_tail(stream, 'clickhouse-server.err.log')
        self.assertEqual(len(tail), 24000)
        self.assertTrue(tail.endswith('fatal startup evidence'))

    def test_archive_symlink_is_not_followed(self):
        stream = io.BytesIO()
        with tarfile.open(fileobj=stream, mode='w') as archive:
            info = tarfile.TarInfo('clickhouse-server.err.log')
            info.type = tarfile.SYMTYPE
            info.linkname = '/etc/shadow'
            archive.addfile(info)
        with self.assertRaises(ValueError): archived_log_tail(stream, 'clickhouse-server.err.log')


if __name__ == '__main__':
    unittest.main()
