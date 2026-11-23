import json
from pathlib import Path
import tempfile
import unittest

from hikyuu_daily_recovery import assert_no_unresolved_writes
from hikyuu_daily_wecom import message_for
from run_hikyuu_daily_incremental import plan_blockers, console_summary


class DirectoryBlockerTests(unittest.TestCase):
    def test_directory_identity_and_conflict_survive_summary_and_notification(self):
        blockers = plan_blockers(dict(conflicts=['WEEK:2026-10-16:index'], metadata=dict(
            ready=False, directory=dict(blocking_differences={'missing_rows':1},
            blocking_examples=[dict(market='BJ',code='920296',name='N文峰',issue='missing_examples')]))))
        report = dict(status='HIKYUU_DAILY_NOT_PUBLISHED_PLAN_REQUIRES_REVIEW',
                      production_writes=True, blockers=blockers)
        self.assertIn('BJ920296',message_for(report))
        self.assertIn('WEEK:2026-10-16:index',message_for(report))
        self.assertEqual(console_summary(report)['blockers'],blockers)

    def test_uncertain_stock_metadata_send_blocks_daily_but_verified_does_not(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            path = root/'stock-metadata-attempts'/'approved.json'
            path.parent.mkdir()
            path.write_text(json.dumps({'status':'SEND_PENDING_OR_ATTEMPTED'}))
            with self.assertRaisesRegex(ValueError,'Unresolved'):
                assert_no_unresolved_writes(root)
            path.write_text(json.dumps({'status':'INSERT_SQL_VERIFIED'}))
            assert_no_unresolved_writes(root)


if __name__ == '__main__':
    unittest.main()
