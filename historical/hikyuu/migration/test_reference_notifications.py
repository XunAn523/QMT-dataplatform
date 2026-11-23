from contextlib import nullcontext
import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import reference_notifications as module
import run_hikyuu_reference_daily as runner
import weight_review_ledger as ledger


def state():
    value = ledger.empty()
    value['change_events'] = {
        'a': dict(symbol=['SH', '688316'], kind='WEIGHT_REVIEW_CHANGED', delivery_status='NOT_SENT'),
        'b': dict(symbol=['SZ', '301049'], kind='WEIGHT_REVIEW_CHANGED', delivery_status='NOT_SENT'),
    }
    return value


class ReferenceNotificationTests(unittest.TestCase):
    def test_delivery_is_recorded_and_not_repeated(self):
        store = [state()]
        messages = []
        def load():
            return copy.deepcopy(store[0])
        def save(value):
            store[0] = copy.deepcopy(value)
        def send(url, text):
            self.assertTrue(all(e['delivery_status'] == 'SENDING_UNCERTAIN'
                                for e in store[0]['change_events'].values()))
            messages.append(text)
        with patch.object(module, 'writer_lock', return_value=nullcontext()), \
             patch.object(module.ledger, 'load', side_effect=load), \
             patch.object(module.ledger, 'save', side_effect=save), \
             patch.object(module, 'credential_webhook', return_value='webhook'):
            self.assertEqual(module.notify_pending(sender=send)['sent'], 2)
            self.assertEqual(module.notify_pending(sender=send)['status'], 'NO_NEW_EVENTS')
        self.assertEqual(len(messages), 1)
        self.assertIn('SH.688316', messages[0])
        self.assertTrue(all(e['delivery_status'] == 'SENT' for e in store[0]['change_events'].values()))

    def test_uncertain_delivery_is_not_automatically_replayed(self):
        store = [state()]
        def send(url, text):
            raise TimeoutError('may have been accepted')
        with patch.object(module, 'writer_lock', return_value=nullcontext()), \
             patch.object(module.ledger, 'load', side_effect=lambda: copy.deepcopy(store[0])), \
             patch.object(module.ledger, 'save', side_effect=lambda value: store.__setitem__(0, copy.deepcopy(value))), \
             patch.object(module, 'credential_webhook', return_value='webhook'):
            first = module.notify_pending(sender=send)
            second = module.notify_pending(sender=lambda *a: self.fail('must not replay'))
        self.assertEqual(first['status'], 'UNCERTAIN_REQUIRES_REVIEW')
        self.assertEqual(second['uncertain'], 2)

    def test_multiple_pending_events_for_one_symbol_use_one_message_line(self):
        value = state()
        value['change_events']['b']['symbol'] = ['SH', '688316']
        messages = []
        with patch.object(module, 'writer_lock', return_value=nullcontext()), \
             patch.object(module.ledger, 'load', return_value=value), \
             patch.object(module.ledger, 'save'), \
             patch.object(module, 'credential_webhook', return_value='webhook'):
            module.notify_pending(sender=lambda url, text: messages.append(text))
        self.assertEqual(messages[0].count('SH.688316'), 1)

    def test_without_credential_events_stay_pending(self):
        value = state()
        with patch.object(module, 'writer_lock', return_value=nullcontext()), \
             patch.object(module.ledger, 'load', return_value=value), \
             patch.object(module.ledger, 'save') as save, \
             patch.object(module, 'credential_webhook', return_value=''):
            self.assertEqual(module.notify_pending()['status'], 'NOT_CONFIGURED')
            save.assert_not_called()
        self.assertTrue(all(e['delivery_status'] == 'NOT_SENT' for e in value['change_events'].values()))

    def test_preflight_never_sends_and_delivery_error_does_not_change_write_status(self):
        report = dict(status='REFERENCE_ONLY_VERIFIED', production_writes=True)
        with patch.object(runner, 'notify_pending') as send:
            self.assertEqual(runner.deliver_notifications(report, 0, execute=False), ({}, 0))
            send.assert_not_called()
        with patch.object(runner, 'mark_failure_recovered', return_value=False), \
             patch.object(runner, 'notify_pending', return_value={'status': 'UNCERTAIN_REQUIRES_REVIEW', 'uncertain': 1}):
            notification, code = runner.deliver_notifications(
                report, 0, execute=True, environ={'CREDENTIALS_DIRECTORY': '/fake'})
        self.assertEqual(code, 2)
        self.assertEqual(notification['status'], 'UNCERTAIN_REQUIRES_REVIEW')
        self.assertEqual(report['status'], 'REFERENCE_ONLY_VERIFIED')
        self.assertTrue(report['production_writes'])

    def test_unknown_event_state_is_rejected(self):
        value = state()
        value['change_events']['a']['delivery_status'] = 'unexpected'
        with patch.object(module, 'writer_lock', return_value=nullcontext()), \
             patch.object(module.ledger, 'load', return_value=value):
            with self.assertRaisesRegex(ValueError, 'Unknown review notification state'):
                module.notify_pending(sender=lambda *a: self.fail('must not send'))

    def test_system_failure_uses_existing_safe_failure_notification(self):
        result = dict(status='REFERENCE_ONLY_STOPPED_REQUIRES_REVIEW',
                      production_writes=None, error_type='TimeoutError')
        with patch.object(runner, 'notify_failure', return_value={'status': 'SENT'}) as send, \
             patch.object(runner, 'notify_pending') as pending:
            notice, code = runner.deliver_notifications(
                result, 1, execute=True, environ={'CREDENTIALS_DIRECTORY': '/fake'})
        self.assertEqual(code, 1)
        self.assertEqual(notice['status'], 'SENT')
        send.assert_called_once()
        pending.assert_not_called()

    def test_same_failure_is_not_repeated_but_recurrence_after_recovery_is_new(self):
        report = dict(status='REFERENCE_ONLY_STOPPED_REQUIRES_REVIEW', production_writes=False,
                      error_type='ValueError', error='source unavailable')
        messages = []
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'failure.json'
            with patch.object(module, 'FAILURE_STATE', path), \
                 patch.object(module, 'writer_lock', return_value=nullcontext()), \
                 patch.object(module, 'credential_webhook', return_value='webhook'), \
                 patch.object(module, 'durable_json', side_effect=lambda p, d: p.write_text(json.dumps(d))):
                send = lambda url, text: messages.append(text)
                self.assertEqual(module.notify_failure(report, sender=send)['status'], 'SENT')
                self.assertEqual(module.notify_failure(report, sender=send)['status'], 'UNCHANGED_ALREADY_NOTIFIED')
                self.assertFalse(module.mark_failure_recovered())
                self.assertEqual(module.notify_failure(report, sender=send)['status'], 'SENT')
        self.assertEqual(len(messages), 2)

    def test_uncertain_failure_is_not_replayed_even_for_different_error(self):
        report = dict(status='REFERENCE_ONLY_STOPPED_REQUIRES_REVIEW', production_writes=None,
                      error_type='TimeoutError', error='timeout')
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'failure.json'
            with patch.object(module, 'FAILURE_STATE', path), \
                 patch.object(module, 'writer_lock', return_value=nullcontext()), \
                 patch.object(module, 'credential_webhook', return_value='webhook'), \
                 patch.object(module, 'durable_json', side_effect=lambda p, d: p.write_text(json.dumps(d))):
                def fail(*args):
                    raise TimeoutError()
                self.assertEqual(module.notify_failure(report, sender=fail)['status'], 'UNCERTAIN_REQUIRES_REVIEW')
                report['error'] = 'a different error'
                self.assertEqual(module.notify_failure(report, sender=lambda *a: self.fail('must not send'))['status'],
                                 'UNCERTAIN_REQUIRES_REVIEW')
                self.assertTrue(module.mark_failure_recovered())


if __name__ == '__main__':
    unittest.main()
