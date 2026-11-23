import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from historical.hikyuu.ingest import daily_packed_delivery as packed
from historical.hikyuu.ingest.daily_market_bundle import bundle_files, load_bundle, sha
from historical.hikyuu.ingest.test_daily_market_bundle import DailyMarketBundleTests
from historical.hikyuu.ingest.run_daily_market_worker import pending


class LocalSFTP:
    def __init__(self):
        self.opens = 0
        self.renames = 0
        self.lose_rename_response = False

    def lstat(self, path): return Path(path).lstat()
    def open(self, path, mode):
        self.opens += 1
        return open(path, mode)
    def rename(self, source, target):
        if Path(target).exists(): raise FileExistsError(target)
        Path(source).rename(target)
        self.renames += 1
        if self.lose_rename_response: raise ConnectionError('uncertain rename')


class PackedTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=Path.cwd())
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.incoming = self.root / 'hikyuu_terminal_samples'
        self.incoming.mkdir()
        self.remote = (self.root / 'qmt_kline').as_posix()
        report, raw = DailyMarketBundleTests().capture()
        self.files = bundle_files(report, raw)
        self.digest = sha(self.files['bundle.json'])
        self.plan = dict(trade_day=report['trade_day'], holdings=[],
                         securities=[dict(symbol=report['code'])])
        self.archive = self.incoming / ('packed_' + self.digest + '.zip')

    def test_roundtrip_two_opens_original_identity_replay_and_discovery(self):
        sftp = LocalSFTP()
        self.assertEqual(packed.deliver_packed(sftp, self.remote, self.files), self.digest)
        self.assertEqual(sftp.opens, 2)  # One write and one full verification read.
        self.assertEqual(pending(self.incoming, self.plan, set()), [])
        folder = packed.materialize(self.archive, self.incoming, self.plan)
        self.assertEqual({p.name:p.read_bytes() for p in folder.iterdir()}, self.files)
        self.assertEqual(len(pending(self.incoming, self.plan, set())), 1)
        load_bundle(folder, self.digest)
        self.assertEqual(packed.materialize(self.archive, self.incoming, self.plan), folder)
        packed.deliver_packed(sftp, self.remote, self.files)
        self.assertEqual(sftp.renames, 1)
        self.assertEqual(sftp.opens, 3)

    def test_uncertain_rename_reuses_verified_remote_archive(self):
        sftp = LocalSFTP()
        sftp.lose_rename_response = True
        with self.assertRaises(ConnectionError): packed.deliver_packed(sftp, self.remote, self.files)
        self.assertEqual(packed.deliver_packed(sftp, self.remote, self.files), self.digest)
        self.assertEqual(sftp.renames, 1)

    def test_corrupt_remote_is_not_overwritten(self):
        self.archive.write_bytes(b'corrupt')
        with self.assertRaises(ValueError): packed.deliver_packed(LocalSFTP(), self.remote, self.files)
        self.assertEqual(self.archive.read_bytes(), b'corrupt')

    def test_unverified_partial_is_never_discovered(self):
        (self.incoming / (self.archive.name + '.partial-abc')).write_bytes(packed.pack(self.files))
        packed.discover_packed(self.incoming, self.plan, set(), lambda x:self.fail(str(x)))
        self.assertEqual(pending(self.incoming, self.plan, set()), [])

    def test_bad_members_and_source_corruption_never_publish(self):
        for change in ('traversal', 'duplicate', 'content', 'plan', 'extra'):
            with self.subTest(change=change):
                files = dict(self.files)
                if change == 'traversal': files['../escape.json'] = b'{}'
                if change == 'content': files['1m-raw.csv'] += b'changed'
                if change == 'extra': files['extra.json'] = b'{}'
                out = io.BytesIO()
                with zipfile.ZipFile(out, 'w') as z:
                    for name, value in files.items(): z.writestr(name, value)
                    if change == 'duplicate': z.writestr('bundle.json', files['bundle.json'])
                self.archive.write_bytes(out.getvalue())
                plan = dict(self.plan, trade_day='2026-11-05') if change == 'plan' else self.plan
                with self.assertRaises(ValueError): packed.materialize(self.archive, self.incoming, plan)
                self.assertEqual(list(self.incoming.glob('sample_*')), [])

    def test_interrupted_local_stage_can_resume_without_publishing_partial(self):
        self.archive.write_bytes(packed.pack(self.files))
        with patch.object(packed, 'load_bundle', side_effect=OSError('disk failure')):
            with self.assertRaises(OSError): packed.materialize(self.archive, self.incoming, self.plan)
        self.assertEqual(list(self.incoming.glob('sample_*')), [])
        folder = packed.materialize(self.archive, self.incoming, self.plan)
        self.assertTrue(folder.is_dir())

    def test_discovery_caches_results_and_reports_invalid_archive_once(self):
        self.archive.write_bytes(b'bad')
        events, inspected = [], set()
        packed.discover_packed(self.incoming, self.plan, inspected, events.append)
        packed.discover_packed(self.incoming, self.plan, inspected, events.append)
        self.assertEqual(len(events), 1)
        self.assertFalse(events[0]['production_writes'])

    def test_manifest_routing_does_not_expand_and_still_requires_full_worker_validation(self):
        damaged=dict(self.files)
        damaged['1m-raw.csv']+=b'bad'
        self.archive.write_bytes(packed.pack(damaged))
        events=[]
        inbox=packed.PackedInbox(self.plan,events.append)
        candidates=inbox.pending(self.incoming,set())
        self.assertEqual(len(candidates),1)
        self.assertFalse(candidates[0]['folder'].exists())
        self.assertEqual(candidates[0]['bundle_sha256'],self.digest)
        self.assertEqual(inbox.pending(self.incoming,{candidates[0]['folder'].name}),[])
        with self.assertRaises(ValueError):
            packed.materialize(candidates[0]['packed'],self.incoming,self.plan)
        self.assertFalse(candidates[0]['folder'].exists())

    def test_manifest_routing_rejects_oversized_or_wrong_identity_once(self):
        files=dict(self.files)
        files['bundle.json']=b'x'*65537
        self.archive.write_bytes(packed.pack(files))
        events=[]
        inbox=packed.PackedInbox(self.plan,events.append)
        self.assertEqual(inbox.pending(self.incoming,set()),[])
        self.assertEqual(inbox.pending(self.incoming,set()),[])
        self.assertEqual(len(events),1)


if __name__ == '__main__': unittest.main()
