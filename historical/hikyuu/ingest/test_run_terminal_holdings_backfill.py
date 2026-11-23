import json
from pathlib import Path
import tempfile
import unittest
import sys
import hashlib
from unittest.mock import Mock, patch

from historical.hikyuu.ingest import run_terminal_holdings_backfill as m
from historical.hikyuu.ingest.terminal_minute_ack import create_ack
from historical.hikyuu.ingest import run_terminal_minute_worker as worker
from historical.hikyuu.ingest import publish_terminal_minute_chunk as publisher
from historical.hikyuu.ingest import inspect_terminal_cache_target as cache_target


class ProducerTests(unittest.TestCase):
    def test_prior_symbol_cache_review_is_carried_across_quarter_jobs(self):
        from historical.hikyuu.ingest import auto_terminal_cache_cleanup as cleanup
        window=dict(start='20211001',end='20211231')
        plan=dict(symbols=['000001.SH'],windows=[window],window_policy='MARKET_QUARTER_92_V1',
                  quiet_symbols=True,prior_cache_deferred_anchor='earlier.json')
        receipt=dict(status='MINUTE_CHUNK_VERIFIED',bundle_sha256='a'*64,code='000001.SH',
                     **window,source_rows=1,inserted_rows=1,identical_rows=0,query_id='x')
        envelope=create_ack(receipt)
        task=m.acknowledge(dict(status='DELIVERED',code='000001.SH',**window,
                                bundle_sha256='a'*64,source_rows=1,seed=True),envelope)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp)
            path=root/'tasks'/(m.task_id('000001.SH',window)+'.json')
            m.save_state(path,task)
            with patch.object(m,'remote_read',return_value=envelope), \
                 patch.object(m.shutil,'disk_usage',return_value=Mock(free=100*1024**3)), \
                 patch.object(cleanup,'advance_cache') as advance:
                result=m.run(Mock(),Mock(),'/data/qmt_kline',plan,root,root,data_dir=root)
            advance.assert_not_called()
            self.assertEqual(result['cache_deferred_anchor'],'earlier.json')
            self.assertEqual(m.load_state(path)['cache_cleanup']['status'],'DEFERRED')

    def test_market_quarter_defers_further_cache_checks_for_same_symbol_and_resumes(self):
        from historical.hikyuu.ingest import auto_terminal_cache_cleanup as cleanup
        windows = [dict(start=f'2023{month:02d}01', end=f'2023{month:02d}28') for month in (10, 7, 4, 1)]
        plan = dict(symbols=['000001.SH'], windows=windows, window_policy='MARKET_QUARTER_92_V1',
                    cache_group_size=2, quiet_symbols=True)
        envelopes = {}
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            for index, window in enumerate(windows):
                sha = str(index) * 64
                receipt = dict(status='MINUTE_CHUNK_VERIFIED', bundle_sha256=sha, code='000001.SH',
                    **window, source_rows=1, inserted_rows=1, identical_rows=0, query_id='x')
                envelope = create_ack(receipt)
                task = m.acknowledge(dict(status='DELIVERED', code='000001.SH', **window,
                    bundle_sha256=sha, source_rows=1, seed=True), envelope)
                m.save_state(root/'tasks'/(m.task_id('000001.SH', window)+'.json'), task)
                envelopes[sha] = envelope
            def defer(api, sftp, remote_root, state, state_path, run_root, data_dir, **kwargs):
                state['cache_cleanup'] = dict(status='DEFERRED', notice=dict(status='CACHE_COVERAGE_UNRESOLVED'))
                m.save_state(state_path, state)
                return state
            with patch.object(m, 'remote_read', side_effect=lambda s, p: envelopes[Path(p).name.removesuffix('.json')]), \
                 patch.object(m.shutil, 'disk_usage', return_value=Mock(free=100*1024**3)), \
                 patch.object(cleanup, 'advance_cache', side_effect=defer) as advance:
                result = m.run(Mock(), Mock(), '/data/qmt_kline', plan, root, root, data_dir=root)
                self.assertEqual(result['counts']['ACK_VERIFIED'], 4)
                self.assertEqual(result['cache_cleanup_counts']['DEFERRED'], 4)
                self.assertEqual(advance.call_count, 1)
                m.run(Mock(), Mock(), '/data/qmt_kline', plan, root, root, data_dir=root)
                self.assertEqual(advance.call_count, 1)

    def test_quarter_encoding_loss_is_preserved_and_not_delivered(self):
        window = dict(start='20240101', end='20240306')
        plan = dict(symbols=['510300.SH'], windows=[window], window_policy='MARKET_QUARTER_92_V1')
        captured = dict(status='CHUNK_CAPTURED_NOT_UPLOADED', candidate=dict(encoding_loss_rows=1))
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            with patch.object(m, 'process', return_value=captured) as process, \
                 patch.object(m, 'deliver') as deliver, \
                 patch.object(m.shutil, 'disk_usage', return_value=Mock(free=100*1024**3)):
                result = m.run(Mock(), Mock(), '/data/qmt_kline', plan, root, root)
            self.assertEqual(result['counts']['REVIEW_REQUIRED'], 1)
            self.assertTrue(process.call_args.kwargs['market_quarter'])
            deliver.assert_not_called()
            state = m.load_state(root/'tasks'/(m.task_id('510300.SH', window)+'.json'))
            self.assertEqual(state['reason'], 'SOURCE_ENCODING_LOSS')
            self.assertTrue(Path(state['manifest']).is_file())

    def test_multiple_acked_months_share_one_complete_cache_check_and_resume(self):
        from historical.hikyuu.ingest import auto_terminal_cache_cleanup as cleanup
        windows = [dict(start=f'2023{month:02d}01', end=f'2023{month:02d}28') for month in range(6, 0, -1)]
        plan = dict(symbols=['600519.SH'], windows=windows)
        envelopes = {}
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            for index, window in enumerate(windows):
                sha = str(index) * 64
                receipt = dict(status='MINUTE_CHUNK_VERIFIED', bundle_sha256=sha, code='600519.SH',
                    **window, source_rows=1, inserted_rows=1, identical_rows=0, query_id='x')
                envelope = create_ack(receipt)
                task = m.acknowledge(dict(status='DELIVERED', code='600519.SH', **window,
                    bundle_sha256=sha, source_rows=1, seed=True), envelope)
                m.save_state(root/'tasks'/(m.task_id('600519.SH', window)+'.json'), task)
                envelopes[sha] = envelope

            def remote(sftp, path):
                return envelopes[Path(path).name.removesuffix('.json')]
            def cleanup_once(api, sftp, remote_root, state, state_path, run_root, data_dir, **kwargs):
                state['cache_cleanup'] = dict(status='CLEANED', snapshot_sha256='f'*64)
                m.save_state(state_path, state)
                return state
            with patch.object(m, 'remote_read', side_effect=remote), \
                 patch.object(m.shutil, 'disk_usage', return_value=Mock(free=100*1024**3)), \
                 patch.object(cleanup, 'advance_cache', side_effect=cleanup_once) as advance:
                result = m.run(Mock(), Mock(), '/data/qmt_kline', plan, root, root, data_dir=root)
                self.assertEqual(advance.call_count, 1)
                self.assertEqual(result['cache_cleanup_counts']['CLEANED'], 1)
                self.assertEqual(result['cache_cleanup_counts']['COVERED_BY_GROUP'], 5)
                result = m.run(Mock(), Mock(), '/data/qmt_kline', plan, root, root, data_dir=root)
                self.assertEqual(advance.call_count, 1)
                self.assertEqual(result['counts']['ACK_VERIFIED'], 6)

    def test_group_cache_conflict_is_recorded_for_all_windows_without_deletion(self):
        from historical.hikyuu.ingest import auto_terminal_cache_cleanup as cleanup
        windows = [dict(start=f'2023{month:02d}01', end=f'2023{month:02d}28') for month in range(3, 0, -1)]
        plan = dict(symbols=['600519.SH'], windows=windows)
        envelopes = {}
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            for index, window in enumerate(windows):
                sha = str(index) * 64
                receipt = dict(status='MINUTE_CHUNK_VERIFIED', bundle_sha256=sha, code='600519.SH',
                    **window, source_rows=1, inserted_rows=1, identical_rows=0, query_id='x')
                envelope = create_ack(receipt)
                state = m.acknowledge(dict(status='DELIVERED', code='600519.SH', **window,
                    bundle_sha256=sha, source_rows=1, seed=True), envelope)
                m.save_state(root/'tasks'/(m.task_id('600519.SH', window)+'.json'), state)
                envelopes[sha] = envelope
            def cleanup_conflict(api, sftp, remote_root, state, state_path, run_root, data_dir, **kwargs):
                state['cache_cleanup'] = dict(status='DEFERRED', reason='conflict')
                m.save_state(state_path, state)
                return state
            with patch.object(m, 'remote_read', side_effect=lambda s, p: envelopes[Path(p).name.removesuffix('.json')]), \
                 patch.object(m.shutil, 'disk_usage', return_value=Mock(free=100*1024**3)), \
                 patch.object(cleanup, 'advance_cache', side_effect=cleanup_conflict):
                result = m.run(Mock(), Mock(), '/data/qmt_kline', plan, root, root, data_dir=root)
            self.assertEqual(result['status'], 'RUN_FINISHED_WITH_UNRESOLVED')
            self.assertEqual(result['cache_cleanup_counts']['DEFERRED'], 3)
            self.assertTrue(all(m.load_state(path)['cache_cleanup']['status'] == 'DEFERRED'
                                for path in (root/'tasks').glob('*.json')))

    def test_unconfirmed_ack_never_triggers_group_cache_deletion(self):
        from historical.hikyuu.ingest import auto_terminal_cache_cleanup as cleanup
        windows = [dict(start=f'2023{month:02d}01', end=f'2023{month:02d}28') for month in range(2, 0, -1)]
        plan = dict(symbols=['600519.SH'], windows=windows)
        envelopes = {}
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            for index, window in enumerate(windows):
                sha = str(index) * 64
                receipt = dict(status='MINUTE_CHUNK_VERIFIED', bundle_sha256=sha, code='600519.SH',
                    **window, source_rows=1, inserted_rows=1, identical_rows=0, query_id='x')
                envelope = create_ack(receipt)
                state = m.acknowledge(dict(status='DELIVERED', code='600519.SH', **window,
                    bundle_sha256=sha, source_rows=1, seed=True), envelope)
                m.save_state(root/'tasks'/(m.task_id('600519.SH', window)+'.json'), state)
                envelopes[sha] = envelope
            with patch.object(m, 'remote_read', side_effect=lambda s, p: envelopes.get(Path(p).name.removesuffix('.json'))
                              if not p.endswith('1'*64+'.json') else None), \
                 patch.object(m.shutil, 'disk_usage', return_value=Mock(free=100*1024**3)), \
                 patch.object(cleanup, 'advance_cache') as advance:
                with self.assertRaisesRegex(ValueError, 'ACK is missing'):
                    m.run(Mock(), Mock(), '/data/qmt_kline', plan, root, root, data_dir=root)
                advance.assert_not_called()

    @unittest.skipUnless(sys.platform == 'win32', 'Windows exclusive cache deletion integration')
    def test_six_month_pipeline_reconciles_every_cached_row_before_one_delete(self):
        from datetime import datetime, timedelta, timezone
        class LocalSftp:
            def __init__(self, base): self.base = base
            def path(self, name): return self.base / name.lstrip('/')
            def lstat(self, name): return self.path(name).lstat()
            def mkdir(self, name, mode=0o750): self.path(name).mkdir(mode=mode)
            def open(self, name, mode): return self.path(name).open(mode)
            def listdir(self, name): return [p.name for p in self.path(name).iterdir()]
            def rename(self, old, new): self.path(old).rename(self.path(new))
        windows = [dict(start=f'2023{month:02d}01', end=f'2023{month:02d}28') for month in range(6, 0, -1)]
        plan = dict(symbols=['600519.SH'], windows=windows)
        header = 'source_index,time,open,high,low,close,volume,amount\n'
        lines = {}
        for month in range(1, 7):
            day = datetime(2023, month, 6, 9, 30, tzinfo=timezone(timedelta(hours=8)))
            lines[f'2023{month:02d}'] = f'{day:%Y%m%d%H%M%S},{int(day.timestamp()*1000)},12.17,12.44,12.03,12.14,100,121700\n'
        def get_local_data(*args, **kwargs):
            start = kwargs['start_time']
            frame = Mock()
            frame.columns = ['time', 'open', 'high', 'low', 'close', 'volume', 'amount']
            frame.to_csv.return_value = header + (lines[start[:6]] if start else ''.join(lines.values()))
            return {'600519.SH': frame}
        api, db = Mock(), Mock()
        api.get_local_data.side_effect = get_local_data
        first = dict(status='FIRST_TERMINAL_MINUTE_PUBLISHED_VERIFIED', production_writes=True, client_readback=True)
        stored, processed, schemas = [], set(), []
        def insert(sql, **_): stored.extend(json.loads(line) for line in sql.split('FORMAT JSONEachRow\n')[1].splitlines())
        db.request.side_effect = insert
        def snapshot(db, bundle):
            rows = [row for row in stored if bundle['start'] <= datetime.fromtimestamp(
                row['date'], timezone(timedelta(hours=8))).strftime('%Y%m%d') <= bundle['end']]
            return dict(table={'uuid': 'table'}, columns=['c'], rows=rows)
        def link(source, target):
            with Path(target).open('xb') as stream: stream.write(Path(source).read_bytes())
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            sftp = LocalSftp(root/'remote')
            sample_root = sftp.path('/data/historical/hikyuu_terminal_samples')
            sample_root.mkdir(parents=True)
            ack_root = sftp.path('/data/historical/hikyuu_terminal_acks')
            cache_ack_root = sftp.path('/data/historical/hikyuu_terminal_cache_acks')
            notice_root = sftp.path('/data/historical/hikyuu_terminal_notices')
            linux_base = root/'linux'
            linux_base.mkdir()
            data_dir = root/'datadir'
            cache_file = data_dir/'SH'/'60'/'600519.DAT'
            cache_file.parent.mkdir(parents=True)
            cache_file.write_bytes(b'whole file, only removed after all six database rows match')
            def server_tick(_):
                folder = next(p for p in sample_root.glob('sample_*') if p.name not in processed)
                processed.add(folder.name)
                checksum = hashlib.sha256((folder/'bundle.json').read_bytes()).hexdigest()
                schema = json.loads((folder/'bundle.json').read_text())['schema']
                schemas.append(schema)
                if schema == 'hikyuu-terminal-minute-chunk-v1':
                    result = worker.process_one(db, folder, checksum, {'600519.SH'}, first,
                        ack_root=ack_root, notices=notice_root, control_root=linux_base/'control')
                    self.assertEqual(result, 'ACK_VERIFIED')
                else:
                    result = worker.process_cache(db, folder, checksum, {'600519.SH'},
                        ack_root=ack_root, cache_ack_root=cache_ack_root, notices=notice_root, delivery=sample_root)
                    self.assertEqual(result, 'CACHE_ACK_VERIFIED')
            fcntl = Mock(LOCK_EX=1, LOCK_NB=2)
            with patch.dict(sys.modules, {'fcntl': fcntl}), patch.object(worker, 'BASE', linux_base), \
                 patch.object(publisher, 'target_snapshot', side_effect=snapshot), \
                 patch.object(cache_target, 'target_snapshot', side_effect=snapshot), \
                 patch.object(publisher, 'durable_json', side_effect=lambda p, v: p.write_text(json.dumps(v))), \
                 patch.object(worker.os, 'link', side_effect=link), \
                 patch.object(m.shutil, 'disk_usage', return_value=Mock(free=100*1024**3)), \
                 patch.object(m.time, 'sleep', side_effect=server_tick):
                result = m.run(api, sftp, '/data/historical/qmt_kline', plan, root/'windows', root, data_dir=data_dir)
            self.assertEqual(result['counts']['ACK_VERIFIED'], 6)
            self.assertEqual(result['cache_cleanup_counts']['COVERED_BY_GROUP'], 5)
            self.assertEqual(len(stored), 6)
            self.assertEqual(schemas.count('hikyuu-terminal-minute-cache-snapshot-v1'), 1)
            self.assertFalse(cache_file.exists())

    def test_producer_delivery_server_publish_and_ack_end_to_end(self):
        class LocalSftp:
            def __init__(self, base): self.base = base
            def path(self, name): return self.base / name.lstrip('/')
            def lstat(self, name): return self.path(name).lstat()
            def mkdir(self, name, mode=0o750): self.path(name).mkdir(mode=mode)
            def open(self, name, mode): return self.path(name).open(mode)
            def listdir(self, name): return [p.name for p in self.path(name).iterdir()]
            def rename(self, old, new): self.path(old).rename(self.path(new))

        frame = Mock()
        frame.columns = ['time', 'open', 'high', 'low', 'close', 'volume', 'amount']
        frame.to_csv.return_value = ('source_index,time,open,high,low,close,volume,amount\n'
            '20240306093000,1709688600000,12.17,12.44,12.03,12.14,100,121700\n')
        api = Mock()
        api.get_local_data.return_value = {'600519.SH': frame}
        plan = dict(symbols=['600519.SH'], windows=[dict(start='20240301', end='20240306')])
        first = dict(status='FIRST_TERMINAL_MINUTE_PUBLISHED_VERIFIED', production_writes=True, client_readback=True)
        stored = []
        db = Mock()
        def insert(sql, **_):
            stored.extend(json.loads(line) for line in sql.split('FORMAT JSONEachRow\n')[1].splitlines())
        db.request.side_effect = insert
        def snapshot(db, bundle):
            return dict(table={'uuid': 'table'}, columns=['c'], rows=list(stored))
        def local_save(path, value):
            path.write_text(json.dumps(value))
        def link(source, target):
            with Path(target).open('xb') as stream:
                stream.write(Path(source).read_bytes())
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            sftp = LocalSftp(root/'remote')
            sample_root = sftp.path('/data/historical/hikyuu_terminal_samples')
            sample_root.mkdir(parents=True)
            ack_root = sftp.path('/data/historical/hikyuu_terminal_acks')
            notice_root = sftp.path('/data/historical/hikyuu_terminal_notices')
            linux_base = root/'linux'
            linux_base.mkdir()
            def server_tick(_):
                folder = next(sample_root.glob('sample_*'))
                checksum = hashlib.sha256((folder/'bundle.json').read_bytes()).hexdigest()
                result = worker.process_one(db, folder, checksum, {'600519.SH'}, first,
                    ack_root=ack_root, notices=notice_root, control_root=linux_base/'control')
                self.assertEqual(result, 'ACK_VERIFIED')
            fcntl = Mock(LOCK_EX=1, LOCK_NB=2)
            with patch.dict(sys.modules, {'fcntl': fcntl}), \
                 patch.object(worker, 'BASE', linux_base), \
                 patch.object(publisher, 'target_snapshot', side_effect=snapshot), \
                 patch.object(publisher, 'durable_json', side_effect=local_save), \
                 patch.object(worker.os, 'link', side_effect=link), \
                 patch.object(m.shutil, 'disk_usage', return_value=Mock(free=100*1024**3)), \
                 patch.object(m.time, 'sleep', side_effect=server_tick):
                result = m.run(api, sftp, '/data/historical/qmt_kline', plan, root/'windows', root)
                self.assertEqual(result['status'], 'RUN_CAPTURED_CHUNKS_ACKED_COVERAGE_NOT_VERIFIED')
                self.assertEqual(result['counts']['ACK_VERIFIED'], 1)
                self.assertEqual(len(stored), 1)
                db.request.assert_called_once()
                states = list((root/'windows'/'tasks').glob('*.json'))
                state = m.load_state(states[0])
                self.assertEqual(state['export_cleanup']['status'], 'VERIFIED')
                self.assertFalse(state['cache_deleted'])
                chunk = Path(state['manifest']).parent
                self.assertFalse((chunk/'1m-raw.csv').exists())
                self.assertFalse((chunk/'min_k-candidate.jsonl').exists())
                self.assertTrue((chunk/'manifest.json').exists())
                result = m.run(api, sftp, '/data/historical/qmt_kline', plan, root/'windows', root)
                self.assertEqual(result['status'], 'RUN_CAPTURED_CHUNKS_ACKED_COVERAGE_NOT_VERIFIED')
                db.request.assert_called_once()
                api.download_history_data.assert_called_once()

    @unittest.skipUnless(sys.platform == 'win32', 'Windows exclusive cache deletion integration')
    def test_producer_to_sql_ack_and_whole_cache_ack_deletes_only_confirmed_dat(self):
        class LocalSftp:
            def __init__(self, base): self.base = base
            def path(self, name): return self.base / name.lstrip('/')
            def lstat(self, name): return self.path(name).lstat()
            def mkdir(self, name, mode=0o750): self.path(name).mkdir(mode=mode)
            def open(self, name, mode): return self.path(name).open(mode)
            def listdir(self, name): return [p.name for p in self.path(name).iterdir()]
            def rename(self, old, new): self.path(old).rename(self.path(new))

        frame = Mock()
        frame.columns = ['time', 'open', 'high', 'low', 'close', 'volume', 'amount']
        frame.to_csv.return_value = ('source_index,time,open,high,low,close,volume,amount\n'
            '20240306093000,1709688600000,12.17,12.44,12.03,12.14,100,121700\n')
        api = Mock()
        api.get_local_data.return_value = {'600519.SH': frame}
        plan = dict(symbols=['600519.SH'], windows=[dict(start='20240301', end='20240306')])
        first = dict(status='FIRST_TERMINAL_MINUTE_PUBLISHED_VERIFIED', production_writes=True, client_readback=True)
        stored, processed = [], set()
        db = Mock()
        def insert(sql, **_):
            stored.extend(json.loads(line) for line in sql.split('FORMAT JSONEachRow\n')[1].splitlines())
        db.request.side_effect = insert
        def snapshot(db, bundle):
            return dict(table={'uuid': 'table'}, columns=['c'], rows=list(stored))
        def local_save(path, value): path.write_text(json.dumps(value))
        def link(source, target):
            with Path(target).open('xb') as stream:
                stream.write(Path(source).read_bytes())
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            sftp = LocalSftp(root/'remote')
            sample_root = sftp.path('/data/historical/hikyuu_terminal_samples')
            sample_root.mkdir(parents=True)
            ack_root = sftp.path('/data/historical/hikyuu_terminal_acks')
            cache_ack_root = sftp.path('/data/historical/hikyuu_terminal_cache_acks')
            notice_root = sftp.path('/data/historical/hikyuu_terminal_notices')
            linux_base = root/'linux'
            linux_base.mkdir()
            data_dir = root/'datadir'
            cache_file = data_dir/'SH'/'60'/'600519.DAT'
            cache_file.parent.mkdir(parents=True)
            cache_file.write_bytes(b'confirmed cache bytes')
            def server_tick(_):
                folder = next(p for p in sample_root.glob('sample_*') if p.name not in processed)
                processed.add(folder.name)
                checksum = hashlib.sha256((folder/'bundle.json').read_bytes()).hexdigest()
                schema = json.loads((folder/'bundle.json').read_text())['schema']
                if schema == 'hikyuu-terminal-minute-chunk-v1':
                    result = worker.process_one(db, folder, checksum, {'600519.SH'}, first,
                        ack_root=ack_root, notices=notice_root, control_root=linux_base/'control')
                    self.assertEqual(result, 'ACK_VERIFIED')
                else:
                    result = worker.process_cache(db, folder, checksum, {'600519.SH'},
                        ack_root=ack_root, cache_ack_root=cache_ack_root, notices=notice_root,
                        delivery=sample_root)
                    self.assertEqual(result, 'CACHE_ACK_VERIFIED')
            fcntl = Mock(LOCK_EX=1, LOCK_NB=2)
            with patch.dict(sys.modules, {'fcntl': fcntl}), patch.object(worker, 'BASE', linux_base), \
                 patch.object(publisher, 'target_snapshot', side_effect=snapshot), \
                 patch.object(cache_target, 'target_snapshot', side_effect=snapshot), \
                 patch.object(publisher, 'durable_json', side_effect=local_save), \
                 patch.object(worker.os, 'link', side_effect=link), \
                 patch.object(m.shutil, 'disk_usage', return_value=Mock(free=100*1024**3)), \
                 patch.object(m.time, 'sleep', side_effect=server_tick):
                result = m.run(api, sftp, '/data/historical/qmt_kline', plan, root/'windows', root,
                               data_dir=data_dir)
                self.assertEqual(result['cache_cleanup_counts']['CLEANED'], 1)
                self.assertFalse(cache_file.exists())
                self.assertEqual(len(stored), 1)
                db.request.assert_called_once()
                result = m.run(api, sftp, '/data/historical/qmt_kline', plan, root/'windows', root,
                               data_dir=data_dir)
                self.assertEqual(result['cache_cleanup_counts']['CLEANED'], 1)
                db.request.assert_called_once()
                api.download_history_data.assert_called_once()

    def test_no_cleanup_without_ack_or_for_seed(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            with self.assertRaisesRegex(ValueError, 'requires a verified ACK'):
                m.clean_acknowledged_exports({'status': 'DELIVERED'}, root/'state.json', root)
            seed = {'status': 'ACK_VERIFIED', 'seed': True}
            self.assertEqual(m.clean_acknowledged_exports(seed, root/'state.json', root), seed)

    def test_state_integrity_blocks_tampering(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            path = Path(tmp)/'task.json'
            m.save_state(path, {'status': 'DELIVERED'})
            self.assertEqual(m.load_state(path)['status'], 'DELIVERED')
            data = json.loads(path.read_text())
            data['data']['status'] = 'ACK_VERIFIED'
            path.write_text(json.dumps(data))
            with self.assertRaisesRegex(ValueError, 'integrity'):
                m.load_state(path)

    def test_verified_server_ack_required_and_bound_to_task(self):
        task = dict(status='DELIVERED', bundle_sha256='a'*64, code='600519.SH',
                    start='20240301', end='20240306', source_rows=1)
        receipt = dict(status='MINUTE_CHUNK_VERIFIED', bundle_sha256='a'*64,
                       code='600519.SH', start='20240301', end='20240306', source_rows=1,
                       inserted_rows=1, identical_rows=0, query_id='x')
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp, \
             patch.object(m, 'remote_read', return_value=create_ack(receipt)):
            result = m.await_result(Mock(), '/data/qmt_kline', task, Path(tmp)/'STOP', timeout=1)
            self.assertEqual(result['status'], 'ACK_VERIFIED')
            self.assertFalse(result['cache_deleted'])

    def test_empty_source_is_unresolved_not_completion(self):
        plan = dict(symbols=['600519.SH'], windows=[dict(start='20240301', end='20240306')])
        api, sftp = Mock(), Mock()
        captured = dict(status='EMPTY_SOURCE_NOT_ACCEPTED', source_rows=0)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp, \
             patch.object(m, 'process', return_value=captured), \
             patch.object(m.shutil, 'disk_usage', return_value=Mock(free=100*1024**3)):
            result = m.run(api, sftp, '/data/qmt_kline', plan, Path(tmp), Path(tmp))
            self.assertEqual(result['status'], 'RUN_FINISHED_WITH_UNRESOLVED')
            self.assertEqual(result['counts']['EMPTY_UNRESOLVED'], 1)
            sftp.open.assert_not_called()

    def test_parallel_serial_mismatch_is_never_uploaded(self):
        plan = dict(symbols=['600519.SH'], windows=[dict(start='20240301', end='20240306')])
        captured = dict(status='CHUNK_CAPTURED_NOT_UPLOADED', source_rows=1,
                        raw_sha256='new', candidate=dict(sha256='encoded'))
        expected = dict(raw_sha256='old', candidate_sha256='encoded', source_rows=1)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp, \
             patch.object(m, 'process', return_value=captured), \
             patch.object(m.shutil, 'disk_usage', return_value=Mock(free=100*1024**3)):
            root, sftp = Path(tmp), Mock()
            result = m.run(Mock(), sftp, '/data/qmt_kline', plan, root, root, expected_sample=expected)
            self.assertEqual(result['counts']['REVIEW_REQUIRED'], 1)
            state = m.load_state(next((root/'tasks').glob('*.json')))
            self.assertEqual(state['reason'], 'PARALLEL_SOURCE_DIFFERS_FROM_SERIAL')
            sftp.open.assert_not_called()

    def test_stop_file_prevents_any_download(self):
        plan = dict(symbols=['600519.SH'], windows=[dict(start='20240301', end='20240306')])
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            (root/'STOP').touch()
            api = Mock()
            result = m.run(api, Mock(), '/data/qmt_kline', plan, root, root)
            self.assertEqual(result['status'], 'STOPPED_BY_USER')
            api.download_history_data.assert_not_called()

    def test_connection_failure_stops_instead_of_marking_missing(self):
        plan = dict(symbols=['600519.SH'], windows=[dict(start='20240301', end='20240306')])
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp, \
             patch.object(m, 'process', side_effect=ConnectionError('offline')), \
             patch.object(m.shutil, 'disk_usage', return_value=Mock(free=100*1024**3)):
            with self.assertRaises(ConnectionError):
                m.run(Mock(), Mock(), '/data/qmt_kline', plan, Path(tmp), Path(tmp))
            state = m.load_state(next((Path(tmp)/'tasks').glob('*.json')))
            self.assertEqual(state['status'], 'COLLECTING')

    def test_completion_is_never_announced_for_partial_or_stopped_run(self):
        sftp = Mock()
        plan = dict(symbols=['600519.SH'], windows=[dict(start='20240301', end='20240306')])
        self.assertIsNone(m.publish_completion(sftp, '/x/qmt_kline', plan,
            dict(status='STOPPED_BY_USER', counts=dict(ACK_VERIFIED=0))))
        with self.assertRaisesRegex(ValueError, 'all planned tasks'):
            m.publish_completion(sftp, '/x/qmt_kline', plan,
                dict(status='RUN_FINISHED_WITH_UNRESOLVED', counts=dict(ACK_VERIFIED=0)))
        sftp.open.assert_not_called()


if __name__ == '__main__':
    unittest.main()
