import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from historical.hikyuu.ingest.auto_terminal_cache_cleanup import advance_cache
from historical.hikyuu.ingest.run_terminal_holdings_backfill import load_state, save_state
from historical.hikyuu.ingest.terminal_cache_ack import make_ack
from historical.hikyuu.ingest.terminal_minute_ack import create_ack
from historical.hikyuu.ingest.terminal_minute_schedule import acknowledge, task_id
from historical.hikyuu.ingest import reconcile_000504_missing_cache as recovery


@unittest.skipUnless(os.name == 'nt', 'Windows exclusive cache cleanup integration')
class AutoCacheTests(unittest.TestCase):
    def setup_case(self, root, *, mismatch=False):
        data_dir = root/'datadir'
        folder = data_dir/'SH'/'60'
        folder.mkdir(parents=True)
        path = folder/'600519.DAT'
        path.write_bytes(b'cached source')
        frame = Mock()
        frame.columns = ['time', 'open', 'high', 'low', 'close', 'volume', 'amount']
        frame.to_csv.return_value = ('source_index,time,open,high,low,close,volume,amount\n'
            '20240306093000,1709688600000,12.17,12.44,12.03,12.14,100,121700\n')
        api = Mock()
        api.get_local_data.return_value = {'600519.SH': frame}
        state = dict(status='ACK_VERIFIED', code='600519.SH', start='20240301', end='20240306',
                     bundle_sha256='a'*64, source_rows=1)
        replies = {}
        def deliver(sftp, remote_root, files):
            digest = hashlib.sha256(files['bundle.json']).hexdigest()
            snapshot = json.loads(files['cache-snapshot.json'])
            if mismatch:
                replies['notice'] = dict(status='CACHE_COVERAGE_UNRESOLVED', bundle_sha256=digest,
                                         missing_rows=1, conflicting_rows=0)
            else:
                result = dict(all_match=True, missing=[], conflicts=[], encoding_losses=[], cached_rows=1,
                    target_table_uuid='uuid', months=[dict(cache_rows=1, identical_rows=1,
                                                           missing_rows=0, conflicting_rows=0)])
                replies['ack'] = make_ack(digest, snapshot, result)
            return digest
        def read(sftp, remote):
            return replies.get('ack') if '/hikyuu_terminal_cache_acks/' in remote else replies.get('notice')
        return api, state, data_dir, path, deliver, read

    def test_full_cache_ack_exclusive_delete_and_resume(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            api, state, data_dir, path, deliver, read = self.setup_case(root)
            state_path = root/'tasks'/'state.json'
            result = advance_cache(api, Mock(), '/data/qmt_kline', state, state_path, root, data_dir,
                                   save_state=save_state, deliver=deliver, remote_read=read)
            self.assertEqual(result['cache_cleanup']['status'], 'CLEANED')
            self.assertTrue(result['cache_deleted'])
            self.assertFalse(path.exists())
            self.assertTrue(result['cache_cleanup']['snapshot_export_deleted'])
            saved = load_state(state_path)
            self.assertEqual(saved['cache_cleanup']['status'], 'CLEANED')
            self.assertEqual(advance_cache(api, Mock(), '/data/qmt_kline', saved, state_path, root, data_dir,
                save_state=save_state, deliver=deliver, remote_read=read)['cache_cleanup']['status'], 'CLEANED')

    def test_unmatched_server_data_defers_without_deleting(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            api, state, data_dir, path, deliver, read = self.setup_case(root, mismatch=True)
            result = advance_cache(api, Mock(), '/data/qmt_kline', state, root/'state.json', root, data_dir,
                                   save_state=save_state, deliver=deliver, remote_read=read)
            self.assertEqual(result['cache_cleanup']['status'], 'DEFERRED')
            self.assertEqual(path.read_bytes(), b'cached source')

    def test_interrupted_move_never_blindly_retried(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            api, state, data_dir, path, deliver, read = self.setup_case(root)
            state['cache_cleanup'] = {'status': 'MOVE_PENDING_OR_ATTEMPTED'}
            with self.assertRaisesRegex(ValueError, 'do not repeat'):
                advance_cache(api, Mock(), '/data/qmt_kline', state, root/'state.json', root, data_dir,
                              save_state=save_state, deliver=deliver, remote_read=read)
            self.assertTrue(path.exists())

    def test_cache_missing_before_move_is_deferred_without_deletion(self):
        from historical.hikyuu.ingest.windows_cache_quarantine import CacheMissingBeforeMove
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            api, state, data_dir, path, deliver, read = self.setup_case(root)
            with patch('historical.hikyuu.ingest.auto_terminal_cache_cleanup.quarantine',
                       side_effect=CacheMissingBeforeMove('cache disappeared before rename')):
                result = advance_cache(api, Mock(), '/data/qmt_kline', state, root/'state.json', root, data_dir,
                                       save_state=save_state, deliver=deliver, remote_read=read)
            self.assertEqual(result['cache_cleanup']['status'], 'DEFERRED')
            self.assertEqual(result['cache_cleanup']['reason'], 'CACHE_MISSING_BEFORE_MOVE')
            self.assertNotEqual(result.get('cache_deleted'), True)
            self.assertTrue(path.exists())

    def test_ambiguous_missing_file_during_move_remains_pending(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            api, state, data_dir, path, deliver, read = self.setup_case(root)
            def ambiguous(*args, **kwargs):
                path.unlink()
                raise FileNotFoundError(str(path))
            with patch('historical.hikyuu.ingest.auto_terminal_cache_cleanup.quarantine', side_effect=ambiguous):
                with self.assertRaises(FileNotFoundError):
                    advance_cache(api, Mock(), '/data/qmt_kline', state, root/'state.json', root, data_dir,
                                  save_state=save_state, deliver=deliver, remote_read=read)
            self.assertEqual(load_state(root/'state.json')['cache_cleanup']['status'], 'MOVE_PENDING_OR_ATTEMPTED')

    def setup_missing_000504(self, root):
        api, _, data_dir, path, _, _ = self.setup_case(root)
        new_path = data_dir/'SZ'/'60'/'000504.DAT'
        new_path.parent.mkdir(parents=True)
        path.rename(new_path)
        frame = api.get_local_data.return_value.pop('600519.SH')
        api.get_local_data.return_value = {'000504.SZ': frame}
        receipt = dict(status='MINUTE_CHUNK_VERIFIED', bundle_sha256='a'*64, code='000504.SZ',
                       **recovery.WINDOW, source_rows=1, inserted_rows=1, identical_rows=0, query_id='x')
        state = acknowledge(dict(status='DELIVERED', code='000504.SZ', **recovery.WINDOW,
                                 bundle_sha256='a'*64, source_rows=1), create_ack(receipt))
        replies = {}
        def deliver(sftp, remote_root, files):
            sha = hashlib.sha256(files['bundle.json']).hexdigest()
            snapshot = json.loads(files['cache-snapshot.json'])
            result = dict(all_match=True, missing=[], conflicts=[], encoding_losses=[], cached_rows=1,
                          target_table_uuid='uuid', months=[dict(cache_rows=1, identical_rows=1,
                          missing_rows=0, conflicting_rows=0)])
            replies['ack'] = make_ack(sha, snapshot, result)
            return sha
        def read(sftp, path):
            return replies.get('ack') if '/hikyuu_terminal_cache_acks/' in path else None
        task = root/'tasks'/(task_id('000504.SZ', recovery.WINDOW)+'.json')
        def ambiguous(*args, **kwargs):
            new_path.unlink()
            raise FileNotFoundError(str(new_path))
        with patch('historical.hikyuu.ingest.auto_terminal_cache_cleanup.quarantine', side_effect=ambiguous):
            with self.assertRaises(FileNotFoundError):
                advance_cache(api, Mock(), '/data/qmt_kline', state, task, root, data_dir,
                              save_state=save_state, deliver=deliver, remote_read=read)
        (root/'STOP').touch()
        return data_dir, task, new_path

    def test_missing_000504_recovery_preserves_evidence_and_never_claims_deletion(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            data_dir, task, original = self.setup_missing_000504(root)
            before = task.read_bytes()
            report = recovery.reconcile(root, data_dir)
            state = load_state(task)
            self.assertEqual(report['status'], 'MISSING_CACHE_RECORDED_FOR_REVIEW')
            self.assertEqual(state['cache_cleanup']['status'], 'DEFERRED')
            self.assertEqual(state['cache_cleanup']['reason'], recovery.REASON)
            self.assertEqual(Path(report['backup']).read_bytes(), before)
            self.assertNotEqual(state.get('cache_deleted'), True)
            self.assertFalse(original.exists())
            self.assertEqual(recovery.reconcile(root, data_dir)['status'], 'MISSING_CACHE_ALREADY_RECORDED')

    def test_missing_000504_recovery_refuses_reappeared_cache(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            data_dir, task, original = self.setup_missing_000504(root)
            before = task.read_bytes()
            original.write_bytes(b'reappeared')
            with self.assertRaisesRegex(ValueError, 'exists'):
                recovery.reconcile(root, data_dir)
            self.assertEqual(task.read_bytes(), before)
            self.assertEqual(original.read_bytes(), b'reappeared')

    def test_cache_changed_after_server_snapshot_is_retained(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            api, state, data_dir, path, deliver, read = self.setup_case(root)
            def deliver_and_change(*args):
                result = deliver(*args)
                path.write_bytes(b'new terminal content')
                return result
            result = advance_cache(api, Mock(), '/data/qmt_kline', state, root/'state.json', root, data_dir,
                                   save_state=save_state, deliver=deliver_and_change, remote_read=read)
            self.assertEqual(result['cache_cleanup']['status'], 'DEFERRED')
            self.assertEqual(path.read_bytes(), b'new terminal content')

    def test_tampered_ack_never_moves_cache(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            api, state, data_dir, path, deliver, read = self.setup_case(root)
            def bad_ack(*args):
                value = read(*args)
                if value is not None and 'data' in value:
                    value['data']['rows'] = 123
                return value
            with self.assertRaisesRegex(ValueError, 'ACK'):
                advance_cache(api, Mock(), '/data/qmt_kline', state, root/'state.json', root, data_dir,
                              save_state=save_state, deliver=deliver, remote_read=bad_ack)
            self.assertEqual(path.read_bytes(), b'cached source')


if __name__ == '__main__':
    unittest.main()
