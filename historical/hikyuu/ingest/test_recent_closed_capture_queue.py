from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from historical.hikyuu.ingest.daily_market_bundle import sha
from historical.hikyuu.ingest.recent_closed_capture_queue import capture_and_deliver, deliver_staged
from historical.hikyuu.ingest.test_recent_closed_process import source
from historical.hikyuu.ingest.test_recent_closed_source import AT, PLAN, evidence


class RecentClosedQueueTests(unittest.TestCase):
    def test_stage_upload_and_restart_reuse_same_immutable_source(self):
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            api = source()
            staged = capture_and_deliver(api, '600900.SH', PLAN, evidence(), AT, root,
                                         lock_factory=lambda _:nullcontext(), deliver=None, stage_only=True)
            uploads = []
            def deliver(files):
                uploads.append(files)
                return sha(files['bundle.json'])
            delivered = deliver_staged('600900.SH', PLAN, evidence(), root, deliver)
            replay = deliver_staged('600900.SH', PLAN, evidence(), root, deliver)
            self.assertEqual(staged['bundle_sha256'], delivered['bundle_sha256'])
            self.assertEqual(api.download_history_data.call_count, 1)
            self.assertEqual(len(uploads), 1)
            self.assertTrue(replay['replay'])

    def test_changed_staged_source_is_not_uploaded(self):
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            staged = capture_and_deliver(source(), '600900.SH', PLAN, evidence(), AT, root,
                                         lock_factory=lambda _:nullcontext(), deliver=None, stage_only=True)
            (root / '600900_SH' / staged['stage_name'] / '1w-raw.csv').write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError, 'digest differs'):
                deliver_staged('600900.SH', PLAN, evidence(), root, lambda files:None)


if __name__ == '__main__':
    unittest.main()
