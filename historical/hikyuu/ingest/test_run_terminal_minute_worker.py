import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from historical.hikyuu.ingest import run_terminal_minute_worker as worker
from historical.hikyuu.ingest.terminal_minute_ack import create_ack


class MinuteWorkerTests(unittest.TestCase):
    def setUp(self):
        self.bundle = dict(code='600519.SH', start='20240301', end='20240306')
        self.receipt = dict(status='MINUTE_CHUNK_VERIFIED', bundle_sha256='a'*64,
            code='600519.SH', start='20240301', end='20240306', source_rows=1,
            inserted_rows=1, identical_rows=0, query_id='x')

    def test_existing_ack_skips_all_database_writes(self):
        db = Mock()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ack = root/'ack'
            ack.mkdir()
            (ack/('a'*64+'.json')).write_text(json.dumps(create_ack(self.receipt)))
            with patch.object(worker, 'load_chunk', return_value=(self.bundle, {}, [1])):
                status = worker.process_one(db, root, 'a'*64, {'600519.SH'}, {}, ack_root=ack,
                                            notices=root/'notices', control_root=root/'control')
            self.assertEqual(status, 'ALREADY_ACKED')
            db.request.assert_not_called()

    def test_empty_source_is_notice_not_ack(self):
        db = Mock()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            def link(source, target):
                with Path(target).open('xb') as stream:
                    stream.write(Path(source).read_bytes())
            with patch.object(worker, 'load_chunk', return_value=(self.bundle, {}, [])), \
                 patch.object(worker.os, 'link', side_effect=link):
                status = worker.process_one(db, root, 'a'*64, {'600519.SH'}, {}, ack_root=root/'ack',
                                            notices=root/'notices', control_root=root/'control')
            self.assertEqual(status, 'EMPTY_SOURCE_UNRESOLVED')
            self.assertFalse((root/'ack'/('a'*64+'.json')).exists())
            db.request.assert_not_called()

    def test_outside_universe_is_ignored(self):
        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(worker, 'load_chunk', return_value=(self.bundle, {}, [1])):
            self.assertEqual(worker.process_one(Mock(), Path(tmp), 'a'*64, {'000001.SZ'}, {}),
                             'OUTSIDE_UNIVERSE')

    def test_publishes_then_issues_ack(self):
        db = Mock()
        fcntl = Mock(LOCK_EX=1, LOCK_NB=2)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            control = root/'control'/'600519_SH_20240301_20240306'
            control.mkdir(parents=True)
            (control/'completed.json').write_text(json.dumps(self.receipt))
            with patch.dict(sys.modules, {'fcntl': fcntl}), patch.object(worker, 'BASE', root), \
                 patch.object(worker, 'load_chunk', return_value=(self.bundle, {}, [1])), \
                 patch.object(worker, 'publish', return_value=self.receipt) as publish, \
                 patch.object(worker, 'write_ack') as ack:
                status = worker.process_one(db, root, 'a'*64, {'600519.SH'}, {}, ack_root=root/'ack',
                                            notices=root/'notices', control_root=root/'control')
                self.assertEqual(status, 'ACK_VERIFIED')
                publish.assert_called_once()
                ack.assert_called_once()

    def test_completion_notice_requires_every_task_accounted_for(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'done.json'
            notice = dict(schema='hikyuu-terminal-run-done-v1', plan_sha256='a'*64,
                total_tasks=51, status='RUN_FINISHED_WITH_UNRESOLVED',
                counts=dict(ACK_VERIFIED=50, EMPTY_UNRESOLVED=1, REVIEW_REQUIRED=0))
            path.write_text(json.dumps(notice))
            self.assertTrue(worker.completed_run(path, 1))
            notice['counts']['ACK_VERIFIED'] = 49
            path.write_text(json.dumps(notice))
            with self.assertRaisesRegex(ValueError, 'Invalid'):
                worker.completed_run(path, 1)

    def test_cache_cleanup_ack_only_after_full_database_match(self):
        snapshot = dict(code='600519.SH', bundle_sha256='a'*64)
        anchor = dict(code='600519.SH', start='20240301', end='20240306')
        fcntl = Mock(LOCK_EX=1, LOCK_NB=2)
        matching = dict(all_match=True, encoding_losses=[], missing=[], conflicts=[])
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ack = root/'ack'
            ack.mkdir()
            (ack/('a'*64+'.json')).write_text(json.dumps(create_ack(self.receipt)))
            with patch.dict(sys.modules, {'fcntl': fcntl}), patch.object(worker, 'BASE', root), \
                 patch.object(worker, 'load_cache_bundle', return_value=(snapshot, [1])), \
                 patch.object(worker, 'load_chunk', return_value=(anchor, {}, [1])), \
                 patch.object(worker, 'compare_cache', return_value=matching), \
                 patch.object(worker, 'make_cache_ack', return_value={'data': {}}), \
                 patch.object(worker, 'write_cache_ack') as writer:
                status = worker.process_cache(Mock(), root, 'b'*64, {'600519.SH'},
                    ack_root=ack, cache_ack_root=root/'cache_ack', notices=root/'notices', delivery=root)
                self.assertEqual(status, 'CACHE_ACK_VERIFIED')
                writer.assert_called_once()

    def test_cache_missing_or_precision_loss_yields_notice_not_cleanup_ack(self):
        snapshot = dict(code='600519.SH', bundle_sha256='a'*64)
        anchor = dict(code='600519.SH', start='20240301', end='20240306')
        fcntl = Mock(LOCK_EX=1, LOCK_NB=2)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ack = root/'ack'
            ack.mkdir()
            (ack/('a'*64+'.json')).write_text(json.dumps(create_ack(self.receipt)))
            result = dict(all_match=False, encoding_losses=[], missing=[1], conflicts=[])
            with patch.dict(sys.modules, {'fcntl': fcntl}), patch.object(worker, 'BASE', root), \
                 patch.object(worker, 'load_cache_bundle', return_value=(snapshot, [1])), \
                 patch.object(worker, 'load_chunk', return_value=(anchor, {}, [1])), \
                 patch.object(worker, 'compare_cache', return_value=result), \
                 patch.object(worker, 'atomic_notice') as notice, \
                 patch.object(worker, 'write_cache_ack') as writer:
                status = worker.process_cache(Mock(), root, 'b'*64, {'600519.SH'},
                    ack_root=ack, cache_ack_root=root/'cache_ack', notices=root/'notices', delivery=root)
                self.assertEqual(status, 'CACHE_COVERAGE_UNRESOLVED')
                notice.assert_called_once()
                writer.assert_not_called()


if __name__ == '__main__':
    unittest.main()
