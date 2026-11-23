import csv
import hashlib
import io
import json
from pathlib import Path
import socket
import sys
import tempfile
import types
import unittest
from unittest.mock import Mock, patch

from historical.hikyuu.ingest import run_terminal_cache_cleanup_trial as trial
from historical.hikyuu.ingest.inspect_terminal_cache_coverage import file_snapshot
from historical.hikyuu.ingest.terminal_cache_ack import make_ack


class CleanupTrialTests(unittest.TestCase):
    def row(self):
        return dict(source_index='20240306093000', time='1709688600000', open='12.17',
                    high='12.44', low='12.03', close='12.14', volume='100', amount='121700')

    def test_reacquisition_requires_exact_rows(self):
        row = self.row()
        self.assertEqual(trial.verify_reacquired([row], [row]), 1)
        with self.assertRaisesRegex(ValueError, 'differ'):
            trial.verify_reacquired([row], [dict(row, volume='101')])
        with self.assertRaisesRegex(ValueError, 'differ'):
            trial.verify_reacquired([row], [])

    @unittest.skipUnless(sys.platform == 'win32', 'Windows actual file handle integration')
    def test_trial_moves_validates_reacquires_and_deletes_only_confirmed_file(self):
        import historical.qmt_kline.delivery.windows_daily_sftp_cli as sftp_module
        class FakeSftp:
            def __init__(self, ack): self.ack = ack
            def lstat(self, path):
                value = self.read(path)
                return types.SimpleNamespace(st_mode=0o100644, st_size=len(value))
            def read(self, path):
                return json.dumps(self.ack).encode() if 'cache_acks' in path else b'original_ack'
            def open(self, path, mode): return io.BytesIO(self.read(path))
            def close(self): pass

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            datadir = root/'terminal'/'datadir'
            folder = datadir/'SH'/'60'
            folder.mkdir(parents=True)
            original = folder/'600519.DAT'
            original.write_bytes(b'old verified cache')
            expected = file_snapshot(original)
            sample = root/'sample'
            sample.mkdir()
            output = io.StringIO()
            writer = csv.DictWriter(output, fieldnames=list(self.row()))
            writer.writeheader()
            writer.writerow(self.row())
            raw = output.getvalue().encode()
            (sample/'1m-raw.csv').write_bytes(raw)
            (sample/'manifest.json').write_text(json.dumps(dict(raw_sha256=hashlib.sha256(raw).hexdigest())))
            (sample/'upload.json').write_text(json.dumps(dict(bundle_sha256='a'*64)))
            snapshot_hash = 'b'*64
            (sample/'report.json').write_text(json.dumps(dict(evidence_sha256=snapshot_hash, code='600519.SH',
                file_stable=True, cached_rows=1, file=expected)))
            snapshot = dict(status='CACHE_COVERAGE_INSPECTED_NO_DELETION', file_stable=True,
                ack_verified=True, cache_deleted=False, cached_rows=1, code='600519.SH',
                cache_path=str(original), file=expected)
            comparison = dict(all_match=True, missing=[], conflicts=[], encoding_losses=[],
                              cached_rows=1, target_table_uuid='id',
                              months=[dict(cache_rows=1, identical_rows=1, missing_rows=0, conflicting_rows=0)])
            ack = make_ack(snapshot_hash, snapshot, comparison)
            api = Mock()
            api.download_history_data.side_effect = lambda *a, **kw: original.write_bytes(b'new cache')
            frame = Mock()
            frame.to_csv.return_value = raw.decode()
            api.get_local_data.return_value = {'600519.SH': frame}
            api.get_data_dir.return_value = str(datadir)
            config = types.SimpleNamespace(remote_root='/data/historical/qmt_kline', password=None,
                                           private_key_passphrase=None)
            argv = ['trial', '--terminal', str(root/'terminal'), '--manifest', str(sample/'manifest.json'),
                    '--upload-receipt', str(sample/'upload.json'), '--cache-report', str(sample/'report.json'),
                    '--snapshot-sha256', snapshot_hash]
            # Replace __file__ so the trial's artifacts remain inside this disposable workspace.
            fake_file = root/'repo'/'historical'/'hikyuu'/'ingest'/'trial.py'
            fake_file.parent.mkdir(parents=True)
            with patch.object(sys, 'argv', argv), patch.object(trial, '__file__', str(fake_file)), \
                 patch.object(socket, 'gethostname', return_value='xuanling07'), \
                 patch.object(trial, 'verify_ack'), \
                 patch.object(trial, 'verify_connection', return_value={'data_directory': str(datadir)}), \
                 patch.object(sftp_module, 'config_from_environment', return_value=config), \
                 patch.object(sftp_module, 'connect_sftp', return_value=(Mock(), FakeSftp(ack))), \
                 patch.dict(sys.modules, {'xtquant': types.SimpleNamespace(xtdata=api)}):
                trial.main()
            self.assertEqual(original.read_bytes(), b'new cache')
            state = next((root/'repo'/'artifacts').rglob('state.json'))
            saved = json.loads(state.read_text())
            self.assertEqual(saved['status'], 'CACHE_TRIAL_VERIFIED')
            self.assertEqual(saved['reacquired_rows'], 1)
            self.assertFalse(Path(saved['quarantine_path']).exists())

    @unittest.skipUnless(sys.platform == 'win32', 'Windows actual file handle integration')
    def test_failed_reacquisition_restores_original_when_no_replacement_exists(self):
        import historical.qmt_kline.delivery.windows_daily_sftp_cli as sftp_module
        class FakeSftp:
            def __init__(self, ack): self.ack = ack
            def read(self, path): return json.dumps(self.ack).encode() if 'cache_acks' in path else b'original_ack'
            def lstat(self, path): return types.SimpleNamespace(st_mode=0o100644, st_size=len(self.read(path)))
            def open(self, path, mode): return io.BytesIO(self.read(path))
            def close(self): pass

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            datadir = root/'terminal'/'datadir'
            folder = datadir/'SH'/'60'
            folder.mkdir(parents=True)
            original = folder/'600519.DAT'
            original.write_bytes(b'old verified cache')
            expected = file_snapshot(original)
            sample = root/'sample'
            sample.mkdir()
            (sample/'manifest.json').write_text(json.dumps(dict(raw_sha256='unused')))
            (sample/'upload.json').write_text(json.dumps(dict(bundle_sha256='a'*64)))
            snapshot_hash = 'b'*64
            (sample/'report.json').write_text(json.dumps(dict(evidence_sha256=snapshot_hash, code='600519.SH',
                file_stable=True, cached_rows=1, file=expected)))
            snapshot = dict(status='CACHE_COVERAGE_INSPECTED_NO_DELETION', file_stable=True,
                ack_verified=True, cache_deleted=False, cached_rows=1, code='600519.SH',
                cache_path=str(original), file=expected)
            comparison = dict(all_match=True, missing=[], conflicts=[], encoding_losses=[],
                cached_rows=1, target_table_uuid='id',
                months=[dict(cache_rows=1, identical_rows=1, missing_rows=0, conflicting_rows=0)])
            ack = make_ack(snapshot_hash, snapshot, comparison)
            api = Mock()
            api.download_history_data.side_effect = RuntimeError('offline')
            config = types.SimpleNamespace(remote_root='/data/historical/qmt_kline', password=None,
                                           private_key_passphrase=None)
            argv = ['trial', '--terminal', str(root/'terminal'), '--manifest', str(sample/'manifest.json'),
                    '--upload-receipt', str(sample/'upload.json'), '--cache-report', str(sample/'report.json'),
                    '--snapshot-sha256', snapshot_hash]
            fake_file = root/'repo'/'historical'/'hikyuu'/'ingest'/'trial.py'
            fake_file.parent.mkdir(parents=True)
            with patch.object(sys, 'argv', argv), patch.object(trial, '__file__', str(fake_file)), \
                 patch.object(socket, 'gethostname', return_value='xuanling07'), \
                 patch.object(trial, 'verify_ack'), \
                 patch.object(trial, 'verify_connection', return_value={'data_directory': str(datadir)}), \
                 patch.object(sftp_module, 'config_from_environment', return_value=config), \
                 patch.object(sftp_module, 'connect_sftp', return_value=(Mock(), FakeSftp(ack))), \
                 patch.dict(sys.modules, {'xtquant': types.SimpleNamespace(xtdata=api)}):
                with self.assertRaises(SystemExit):
                    trial.main()
            self.assertEqual(original.read_bytes(), b'old verified cache')
            saved = json.loads(next((root/'repo'/'artifacts').rglob('state.json')).read_text())
            self.assertTrue(saved['original_restored'])
            self.assertFalse(saved['cache_deleted'])


if __name__ == '__main__':
    unittest.main()
