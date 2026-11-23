import hashlib
import json
import sys
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from historical.hikyuu.ingest import run_terminal_holdings_backfill as producer
from historical.hikyuu.ingest import run_market_minute_worker as worker
from historical.hikyuu.ingest.collect_terminal_minute_chunk import process
from historical.hikyuu.ingest.market_minute_contract import beijing_floor, market_batch_root, expected_older_quarters
from historical.hikyuu.ingest.run_terminal_market_backfill import marker_for
from historical.hikyuu.ingest.terminal_minute_chunk_bundle import bundle_files
from historical.hikyuu.ingest import publish_terminal_minute_chunk as publisher
from historical.hikyuu.ingest import run_terminal_minute_worker as old_worker


class MarketQuarterPipelineTests(unittest.TestCase):
    def test_beijing_boundary_requires_matching_sources(self):
        item = dict(symbol='920339.BJ', category='stock', terminal_status='OBSERVED',
                    terminal_open_date='20221117', recorded_start=20221117)
        self.assertEqual(beijing_floor(item), '20221117')
        for changed in ({'terminal_open_date': None}, {'recorded_start': 20221118},
                        {'terminal_status': 'NO_INSTRUMENT_DETAIL'}):
            with self.assertRaises(ValueError):
                beijing_floor(dict(item, **changed))
        self.assertIsNone(beijing_floor(dict(symbol='000001.SH', category='index')))

    def test_prelisting_quarter_never_downloaded_and_resume_is_stable(self):
        windows = [dict(start='20221001', end='20221231'), dict(start='20220701', end='20220930')]
        plan = dict(symbols=['920339.BJ'], windows=windows, window_policy='MARKET_QUARTER_92_V1',
                    beijing_floors={'920339.BJ': '20221117'}, quiet_symbols=True)
        captured = dict(status='EMPTY_SOURCE_NOT_ACCEPTED')
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            with patch.object(producer, 'process', return_value=captured) as capture, \
                 patch.object(producer.shutil, 'disk_usage', return_value=Mock(free=100*1024**3)):
                result = producer.run(Mock(), Mock(), '/x/qmt_kline', plan, root, root)
                again = producer.run(Mock(), Mock(), '/x/qmt_kline', plan, root, root)
            self.assertEqual(result['counts'], again['counts'])
            self.assertEqual(result['counts']['PRE_LISTING_EXCLUDED'], 1)
            self.assertEqual(result['counts']['EMPTY_UNRESOLVED'], 1)
            self.assertEqual(capture.call_count, 1)
            self.assertEqual(capture.call_args.kwargs['effective_start'], '20221117')

    def test_server_verifies_boundary_and_keeps_index_source_volume(self):
        api, frame = Mock(), Mock()
        frame.columns = ['time', 'open', 'high', 'low', 'close', 'volume', 'amount']
        frame.to_csv.return_value = ('source_index,time,open,high,low,close,volume,amount\n'
                                     '20240306093000,1709688600000,12.17,12.44,12.03,12.14,123,121700\n')
        api.get_local_data.return_value = {'000001.SH': frame}
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            manifest = process(api, '000001.SH', '20240101', '20240306', root, market_quarter=True)
            (root / 'manifest.json').write_text(json.dumps(manifest))
            files = bundle_files(root / 'manifest.json')
            received = root / 'received'
            received.mkdir()
            for name, payload in files.items():
                (received / name).write_bytes(payload)
            sha = hashlib.sha256(files['bundle.json']).hexdigest()
            windows = [dict(start='20240101', end='20240306')]
            _, rows = worker.validate_chunk(received, sha, {'000001.SH'}, windows, {})
            self.assertEqual(rows[0]['volume'], 123000)  # Hikyuu /1000 codec yields source 123.
            with self.assertRaisesRegex(ValueError, 'boundary'):
                worker.validate_chunk(received, sha, {'000001.SH'}, windows, {'000001.SH': '20240201'})
            with self.assertRaisesRegex(ValueError, 'outside market batch'):
                worker.validate_chunk(received, sha, {'600519.SH'}, windows, {})

    def test_batch_marker_is_hash_and_count_bound(self):
        sha, symbols = 'a'*64, ['000001.SH', '920339.BJ']
        counts = dict(ACK_VERIFIED=10, EMPTY_UNRESOLVED=2, REVIEW_REQUIRED=0, PRE_LISTING_EXCLUDED=6)
        marker = marker_for(sha, 0, symbols, counts)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            path = Path(tmp) / 'done.json'
            path.write_text(json.dumps(marker))
            self.assertTrue(worker.validate_done(path, sha, 0, symbols))
            with self.assertRaises(ValueError):
                worker.validate_done(path, sha, 1, symbols)
            with self.assertRaises(ValueError):
                worker.validate_done(path, sha, 0, list(reversed(symbols)))
        with self.assertRaises(ValueError):
            marker_for(sha, 0, symbols, dict(counts, ACK_VERIFIED=9))

    def test_completed_batch_skips_only_when_every_delivery_has_valid_receipt(self):
        from historical.hikyuu.ingest.terminal_minute_ack import create_ack
        sha, code = 'a'*64, '600519.SH'
        windows = expected_older_quarters()
        counts = dict(ACK_VERIFIED=1, EMPTY_UNRESOLVED=7, REVIEW_REQUIRED=0, PRE_LISTING_EXCLUDED=0)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            batch=Path(tmp)
            (batch/'market_done.json').write_text(json.dumps(marker_for(sha, 0, [code], counts, window_count=8)))
            incoming=batch/'hikyuu_terminal_samples'; incoming.mkdir()
            acks=batch/'hikyuu_terminal_acks'; acks.mkdir()
            manifest=json.dumps(dict(code=code,start=windows[0]['start'],end=windows[0]['end'],source_rows=1)).encode()
            bundle=dict(schema='hikyuu-terminal-minute-quarter-v1', code=code, **windows[0],
                        database_written=False, files={'chunk-manifest.json':dict(bytes=len(manifest),sha256=hashlib.sha256(manifest).hexdigest())})
            raw=json.dumps(bundle).encode(); digest=hashlib.sha256(raw).hexdigest()
            folder=incoming/('sample_'+digest[:24]); folder.mkdir()
            (folder/'bundle.json').write_bytes(raw); (folder/'chunk-manifest.json').write_bytes(manifest)
            receipt=dict(status='MINUTE_CHUNK_VERIFIED',bundle_sha256=digest,code=code,**windows[0],
                         source_rows=1,inserted_rows=1,identical_rows=0,query_id='q')
            ack=acks/(digest+'.json'); ack.write_text(json.dumps(create_ack(receipt)))
            self.assertTrue(worker.settled_completed_batch(batch,sha,0,[code],windows))
            from historical.hikyuu.ingest.terminal_minute_ack import digest as receipt_digest
            snapshot=dict(schema='hikyuu-terminal-minute-cache-snapshot-v1',code=code,
                          database_written=False,cache_deleted=False)
            raw_cache=json.dumps(snapshot).encode(); cache_digest=hashlib.sha256(raw_cache).hexdigest()
            cache=incoming/('sample_'+cache_digest[:24]); cache.mkdir(); (cache/'bundle.json').write_bytes(raw_cache)
            cache_acks=batch/'hikyuu_terminal_cache_acks'; cache_acks.mkdir()
            body=dict(schema='hikyuu-terminal-cache-coverage-v1',status='CACHE_ROWS_VERIFIED',
                      snapshot_sha256=cache_digest,code=code,production_writes=False)
            cache_ack=cache_acks/(cache_digest+'.json')
            cache_ack.write_text(json.dumps(dict(data=body,sha256=receipt_digest(body))))
            self.assertTrue(worker.settled_completed_batch(batch,sha,0,[code],windows))
            cache_ack.unlink()
            self.assertFalse(worker.settled_completed_batch(batch,sha,0,[code],windows))
            notices=batch/'hikyuu_terminal_notices'; notices.mkdir()
            notice=notices/(cache_digest+'.json')
            notice.write_text(json.dumps(dict(status='CACHE_COVERAGE_UNRESOLVED',bundle_sha256=cache_digest,code=code)))
            self.assertTrue(worker.settled_completed_batch(batch,sha,0,[code],windows))
            notice.write_text(json.dumps(dict(status='CACHE_COVERAGE_UNRESOLVED',bundle_sha256=cache_digest,code='000001.SZ')))
            self.assertFalse(worker.settled_completed_batch(batch,sha,0,[code],windows))
            notice.write_text(json.dumps(dict(status='CACHE_COVERAGE_UNRESOLVED',bundle_sha256=cache_digest,code=code)))
            ack.unlink()
            self.assertFalse(worker.settled_completed_batch(batch,sha,0,[code],windows))
            ack.write_text('{}')
            self.assertFalse(worker.settled_completed_batch(batch,sha,0,[code],windows))

    def test_quarter_index_reaches_publisher_without_volume_rescaling(self):
        api, frame = Mock(), Mock()
        frame.columns = ['time', 'open', 'high', 'low', 'close', 'volume', 'amount']
        frame.to_csv.return_value = ('source_index,time,open,high,low,close,volume,amount\n'
                                     '20240306093000,1709688600000,12.17,12.44,12.03,12.14,123,121700\n')
        api.get_local_data.return_value = {'000001.SH': frame}
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            report = process(api, '000001.SH', '20240101', '20240306', root, market_quarter=True)
            (root / 'manifest.json').write_text(json.dumps(report))
            files = bundle_files(root / 'manifest.json')
            folder = root / 'received'
            folder.mkdir()
            for name, payload in files.items():
                (folder / name).write_bytes(payload)
            sha = hashlib.sha256(files['bundle.json']).hexdigest()
            worker.validate_chunk(folder, sha, {'000001.SH'}, [{'start': '20240101', 'end': '20240306'}], {})
            stored = []
            db = Mock()
            db.request.side_effect = lambda sql, **kw: stored.extend(
                json.loads(line) for line in sql.split('FORMAT JSONEachRow\n')[1].splitlines())
            snapshot = lambda db, bundle: dict(table={'uuid': 't'}, columns=['c'], rows=list(stored))
            first = dict(status='FIRST_TERMINAL_MINUTE_PUBLISHED_VERIFIED',
                         production_writes=True, client_readback=True)
            fcntl = Mock(LOCK_EX=1, LOCK_NB=2)
            def link(source, target):
                Path(target).write_bytes(Path(source).read_bytes())
            with patch.dict(sys.modules, {'fcntl': fcntl}), patch.object(old_worker, 'BASE', root), \
                 patch.object(publisher, 'target_snapshot', side_effect=snapshot), \
                 patch.object(publisher, 'durable_json', side_effect=lambda path, value: path.write_text(json.dumps(value))), \
                 patch.object(old_worker.os, 'link', side_effect=link):
                result = old_worker.process_one(db, folder, sha, {'000001.SH'}, first,
                    ack_root=root/'acks', notices=root/'notices', control_root=root/'controls')
            self.assertEqual(result, 'ACK_VERIFIED')
            self.assertEqual(stored[0]['volume'], 123000)

    def test_batch_namespace_does_not_escape(self):
        self.assertIn('market-run-' + 'a'*64 + '/batch-0003/',
                      market_batch_root('/x/qmt_kline', 'a'*64, 3))
        with self.assertRaises(ValueError):
            market_batch_root('/x/qmt_kline', 'a'*64, -1)


if __name__ == '__main__':
    unittest.main()
