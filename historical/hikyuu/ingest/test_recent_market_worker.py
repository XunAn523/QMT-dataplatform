import json
import os
from datetime import datetime, timedelta, timezone
from contextlib import ExitStack, nullcontext, redirect_stdout
from io import StringIO
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from historical.hikyuu.ingest.daily_ack_snapshot import SnapshotPublisher
from historical.hikyuu.ingest.daily_packed_delivery import materialize, pack
from historical.hikyuu.ingest.recent_market_process import process
from historical.hikyuu.ingest.run_recent_market_worker import acknowledged, limited_url, publish_failure
from historical.hikyuu.ingest.run_terminal_minute_worker import atomic_notice
from historical.hikyuu.ingest.test_recent_market_process import CALENDAR, PLAN, FakeDB, fixture
from historical.hikyuu.ingest import run_recent_market_worker as worker


class RecentWorkerTests(unittest.TestCase):
    def test_daily_priority_starts_at_1520_and_active_daily_always_yields(self):
        zone=timezone(timedelta(hours=8))
        for hour,minute,state,expected in ((14,40,'inactive',True),(15,19,'inactive',True),
                                           (15,20,'inactive',False),(14,0,'active',False)):
            with self.subTest(hour=hour,minute=minute,state=state):
                clock=Mock()
                clock.now.return_value=datetime(2026,11,12,hour,minute,tzinfo=zone)
                with patch.object(worker,'datetime',clock), patch.object(worker.subprocess,'run',
                        return_value=SimpleNamespace(returncode=0,stdout=state)):
                    self.assertEqual(worker.PriorityGate().may_start(),expected)

    def test_preflight_processes_only_sample_without_production_locks_or_writes(self):
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            digest = 'a' * 64
            plan_sha = 'b' * 64
            day = '2026-10-28'
            code = '600900.SH'
            plan = dict(start=day, end=day, securities=[dict(symbol=code), dict(symbol='000333.SZ')])
            calendar = dict(markets={'SH':dict(days=[day]), 'SZ':dict(days=[day])})
            incoming = root / 'deliveries' / 'hikyuu_terminal_recent' / ('run_' + plan_sha) / 'day_20261028' / 'hikyuu_terminal_samples'
            incoming.mkdir(parents=True)
            class Inbox:
                def __init__(self, *_): pass
                def pending(self, incoming, seen):
                    values = [dict(code='000333.SZ', bundle_sha256='c'*64, folder=incoming/'skip', packed=incoming/'skip.zip'),
                              dict(code=code, bundle_sha256=digest, folder=incoming/'sample', packed=incoming/'sample.zip')]
                    return [item for item in values if item['folder'].name not in seen]
            class Publisher:
                def __init__(self, *_): pass
                def flush(self): pass
                def flush_if_due(self): pass
            class Transport:
                def open(self, *_): raise AssertionError('unexpected HTTP request')
                def close(self): pass
            class DB:
                def rows(self, sql):
                    self_query = 'SELECT timezone() AS timezone'
                    if sql != self_query: raise AssertionError('unexpected database query')
                    return [dict(timezone='Asia/Shanghai')]
                def request(self, *_args, **_kwargs): raise AssertionError('unexpected database write')
            def reconcile(*_args, lock_factory, execute, **_kwargs):
                self.assertFalse(execute)
                with lock_factory('min_k'): pass
                return dict(code=code, trade_day=day, bundle_sha256=digest, production_writes=False,
                            periods=[dict(status='PREFLIGHT_PASSED', before={}) for _ in range(7)])
            fake_fcntl = SimpleNamespace(LOCK_EX=1, LOCK_NB=2, LOCK_UN=4, flock=lambda *_:None)
            output = StringIO()
            argv = ['worker', '--plan-sha256', plan_sha, '--mode', 'preflight', '--exit-after', '1',
                    '--preflight-symbol', code]
            overrides = [
                patch.object(worker, 'STOP', False),
                patch.object(worker, 'os', SimpleNamespace(name='posix', geteuid=lambda:0)),
                patch.object(worker, 'DELIVERY', root/'deliveries'), patch.object(worker, 'BASE', root/'base'),
                patch.object(worker, 'CONTROL', root/'control'),
                patch.object(worker, 'load_inputs', return_value=(plan, calendar)),
                patch.object(worker, 'PriorityGate', return_value=SimpleNamespace(may_start=lambda:True)),
                patch.object(worker, 'auth_and_db', return_value=({}, DB())),
                patch.object(worker, 'validate_layout', return_value={}),
                patch.object(worker, 'DailyHTTPTransport', Transport), patch.object(worker, 'PackedInbox', Inbox),
                patch.object(worker, 'ClosedInbox', return_value=SimpleNamespace()),
                patch.object(worker, 'SnapshotPublisher', Publisher), patch.object(worker, 'materialize', return_value=root),
                patch.object(worker, 'inspect_source', return_value=dict(code=code, trade_day=day)),
                patch.object(worker, 'process', side_effect=reconcile),
                patch.object(worker, 'checked_writer_lock', side_effect=AssertionError('production lock acquired')),
                patch.object(worker.signal, 'signal'), patch.dict(sys.modules, {'fcntl':fake_fcntl}),
                patch.object(sys, 'argv', argv), redirect_stdout(output),
            ]
            with ExitStack() as stack:
                for override in overrides: stack.enter_context(override)
                worker.main()
            records = [json.loads(line) for line in output.getvalue().splitlines()]
            final = records[-1]
            self.assertEqual((final['status'], final['processed'], final['expected']),
                             ('RECENT_PREFLIGHT_FINISHED', 1, 1))
            self.assertFalse(final['production_writes'])

    def test_failure_does_not_replace_a_durable_success_after_snapshot_failure(self):
        class Publisher:
            def add(self, *_):
                raise RuntimeError('snapshot unavailable')
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            directory = Path(tmp)
            path = directory / ('a' * 64 + '.json')
            path.write_text('{"status":"SYMBOL_VERIFIED"}', encoding='utf-8')
            with self.assertRaisesRegex(RuntimeError, 'Durable result already exists'):
                publish_failure(directory, 'a' * 64, {'status':'SYMBOL_REQUIRES_REVIEW'}, Publisher())
            self.assertEqual(json.loads(path.read_text())['status'], 'SYMBOL_VERIFIED')

    def test_limits_preserve_insert_query_identity(self):
        query = parse_qs(urlsplit(limited_url(
            'http://127.0.0.1:8123/?query_id=abc&async_insert=0&max_threads=4')).query)
        self.assertEqual(query['query_id'], ['abc'])
        self.assertEqual(query['async_insert'], ['0'])
        self.assertEqual(query['max_threads'], ['2'])
        self.assertEqual(query['max_execution_time'], ['60'])

    def test_packed_source_to_durable_ack_does_not_claim_long_periods_verified(self):
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            original, incoming, ack_dir = root / 'original', root / 'incoming', root / 'ack'
            original.mkdir(); incoming.mkdir()
            bundle = fixture(original)
            files = {path.name: path.read_bytes() for path in original.iterdir()}
            archive = incoming / ('packed_' + bundle + '.zip')
            archive.write_bytes(pack(files))
            folder = materialize(archive, incoming, dict(trade_day='2026-10-28',
                                                          securities=[dict(symbol='600900.SH')]))
            db = FakeDB()
            result = process(db, folder, bundle, PLAN, CALENDAR, root / 'journal',
                             lock_factory=lambda table: nullcontext(), may_start=lambda: True, execute=True,
                             write_guard=lambda *args:None)
            ack = acknowledged(result, 'a' * 64)
            if os.name == 'nt':
                # Linux uses a hard link; the Windows sandbox disallows it.
                with patch('historical.hikyuu.ingest.run_terminal_minute_worker.os.link', side_effect=os.replace):
                    atomic_notice(ack_dir, bundle, ack)
            else:
                atomic_notice(ack_dir, bundle, ack)
            publisher = SnapshotPublisher(ack_dir, 'a' * 64, '2026-10-28')
            self.assertEqual(ack['status'], 'SYMBOL_PARTIAL_REQUIRES_REVIEW')
            self.assertEqual(len(ack['periods']), 12)
            self.assertFalse(ack['historical_asof_verified'])
            self.assertEqual(db.writes, 7)
            self.assertIn(bundle, publisher.entries)
            self.assertEqual(json.loads((ack_dir / (bundle + '.json')).read_text())['code'], '600900.SH')


if __name__ == '__main__':
    unittest.main()
