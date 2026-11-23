import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from historical.hikyuu.ingest.daily_packed_delivery import pack
from historical.hikyuu.ingest.recent_closed_inbox import ClosedInbox
from historical.hikyuu.ingest.recent_closed_source import bundle_files, capture
from historical.hikyuu.ingest.test_recent_closed_source import AT, PLAN, evidence, qmt_source


class RecentClosedInboxTests(unittest.TestCase):
    def test_only_hash_bound_known_symbols_are_discovered(self):
        report, raw = capture(qmt_source(), '600900.SH', PLAN, evidence(), AT)
        files = bundle_files(report, raw)
        digest = hashlib.sha256(files['bundle.json']).hexdigest()
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            path = root / ('packed_' + digest + '.zip')
            path.write_bytes(pack(files))
            events = []
            inbox = ClosedInbox(PLAN, events.append)
            pending = inbox.pending(root, set())
            self.assertEqual([(x['code'], x['bundle_sha256']) for x in pending], [('600900.SH', digest)])
            self.assertEqual(inbox.pending(root, {path.name}), [])
            self.assertEqual(events, [])


if __name__ == '__main__':
    unittest.main()
