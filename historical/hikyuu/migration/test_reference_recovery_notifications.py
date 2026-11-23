from contextlib import nullcontext
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import reference_recovery_notifications as module


class RecoveryNotificationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=Path.cwd())
        self.addCleanup(self.tmp.cleanup)
        self.patches = [patch.object(module, 'CONTROL', Path(self.tmp.name)),
                        patch.object(module, 'writer_lock', return_value=nullcontext()),
                        patch.object(module, 'credential_webhook', return_value='secret'),
                        patch.object(module, 'durable_json', side_effect=lambda p,v:
                                     p.write_text(json.dumps(v), encoding='utf-8'))]
        for item in self.patches:
            item.start()
            self.addCleanup(item.stop)

    def test_directory_success_notifies_once_and_exposes_market_gap(self):
        result=dict(status='DIRECTORY_RETRY_VERIFIED', original_report_directory='/old', inserted_rows=1)
        sender=Mock()
        self.assertEqual(module.notify_recovery('directory', result, sender=sender)['status'], 'SENT')
        replay=dict(status='DIRECTORY_RETRY_NOT_REQUIRED', completed_recovery=result)
        self.assertEqual(module.notify_recovery('directory', replay, sender=sender)['status'], 'ALREADY_SENT')
        self.assertEqual(sender.call_count, 1)
        self.assertIn('行情仍需补采', sender.call_args.args[1])

    def test_ambiguous_send_is_not_sent_twice(self):
        result=dict(status='DIRECTORY_RETRY_VERIFIED', original_report_directory='/old', inserted_rows=1)
        sender=Mock(side_effect=TimeoutError())
        self.assertEqual(module.notify_recovery('directory', result, sender=sender)['status'], 'SEND_UNCERTAIN')
        self.assertEqual(module.notify_recovery('directory', result, sender=sender)['status'], 'SEND_UNCERTAIN')
        self.assertEqual(sender.call_count, 1)

    def test_pending_reference_is_not_misreported_as_recovered(self):
        sender=Mock()
        result=dict(status='REFERENCE_ONLY_UPDATES_RETRY_PENDING', retry_exhausted=True,
                    production_writes=True, recovery_id='a'*64)
        self.assertEqual(module.notify_recovery('reference', result, sender=sender)['status'], 'NO_RECOVERY_EVENT')
        sender.assert_not_called()

    def test_reference_success_is_replayed_only_as_notification(self):
        sender=Mock()
        result=dict(status='HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED',
                    recovery_id='b'*64, finance_inserted_rows=1, weight_updated_rows=2)
        self.assertEqual(module.notify_recovery('reference', result, sender=sender)['status'], 'SENT')
        replay=dict(status='REFERENCE_RETRY_NOT_REQUIRED', completed_recovery=result)
        self.assertEqual(module.notify_recovery('reference', replay, sender=sender)['status'], 'ALREADY_SENT')
        self.assertEqual(sender.call_count, 1)


if __name__ == '__main__':
    unittest.main()
