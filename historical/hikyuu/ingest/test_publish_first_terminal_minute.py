import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import historical.hikyuu.ingest.publish_first_terminal_minute as publisher
from historical.hikyuu.ingest.test_preflight_terminal_minute import row


class PublishTests(unittest.TestCase):
    def setUp(self):
        self.candidate = [row()]
        self.pinned = dict(status='MINUTE_BATCH_PREFLIGHT_NO_WRITES', target_rows=0,
            conflicts=[], target_only_rows=0, missing=self.candidate, target_before=[],
            table={'uuid': 'x'}, columns=['x'])
        self.after = dict(self.pinned, target_rows=1, missing=[], target_before=self.candidate)
        self.bundle = dict(code='600519.SH', day='20240306')

    def run_publish(self, root, db, client):
        return publisher.publish(db, {}, Path('sample'), 'hash', Path('proof'), self.pinned, root, client)

    @staticmethod
    def save(path, value):
        path.write_text(json.dumps(value))

    def test_insert_once_and_reconcile_before_receipt(self):
        db, client = Mock(), Mock()
        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(publisher, 'preflight', side_effect=[self.pinned, self.after]), \
             patch.object(publisher, 'load_bundle', return_value=(self.bundle, {'min_k': self.candidate})), \
             patch.object(publisher, 'sample_quality', return_value={'outliers': 15}), \
             patch.object(publisher, 'durable_json', side_effect=self.save):
            result = self.run_publish(Path(tmp), db, client)
            self.assertEqual(result['status'], 'FIRST_TERMINAL_MINUTE_PUBLISHED_VERIFIED')
            db.request.assert_called_once()
            client.assert_called_once()
            marker = json.loads((Path(tmp) / 'insert-attempt.json').read_text())
            self.assertEqual(marker['status'], 'VERIFIED')
            self.assertEqual(json.loads((Path(tmp) / 'source-quality.json').read_text())['outliers'], 15)

    def test_lost_ack_blocks_retry_even_if_target_now_empty(self):
        db = Mock()
        db.request.side_effect = TimeoutError('uncertain')
        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(publisher, 'preflight', return_value=self.pinned), \
             patch.object(publisher, 'load_bundle', return_value=(self.bundle, {'min_k': self.candidate})), \
             patch.object(publisher, 'sample_quality', return_value={'outliers': 15}), \
             patch.object(publisher, 'durable_json', side_effect=self.save):
            with self.assertRaises(TimeoutError):
                self.run_publish(Path(tmp), db, Mock())
            with self.assertRaisesRegex(ValueError, 'do not resend'):
                self.run_publish(Path(tmp), db, Mock())
            self.assertEqual(db.request.call_count, 1)

    def test_target_or_schema_drift_stops_before_insert(self):
        db = Mock()
        changed = copy.deepcopy(self.pinned)
        changed['table']['uuid'] = 'changed'
        with tempfile.TemporaryDirectory() as tmp, patch.object(publisher, 'preflight', return_value=changed):
            with self.assertRaisesRegex(ValueError, 'Preflight changed'):
                self.run_publish(Path(tmp), db, Mock())
        db.request.assert_not_called()

    def test_client_failure_leaves_attempt_unverified(self):
        db, client = Mock(), Mock(side_effect=ValueError('client mismatch'))
        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(publisher, 'preflight', side_effect=[self.pinned, self.after]), \
             patch.object(publisher, 'load_bundle', return_value=(self.bundle, {'min_k': self.candidate})), \
             patch.object(publisher, 'sample_quality', return_value={'outliers': 15}), \
             patch.object(publisher, 'durable_json', side_effect=self.save):
            with self.assertRaisesRegex(ValueError, 'client mismatch'):
                self.run_publish(Path(tmp), db, client)
            self.assertEqual(json.loads((Path(tmp) / 'insert-attempt.json').read_text())['status'], 'INSERT_PENDING_OR_ATTEMPTED')
            self.assertFalse((Path(tmp) / 'completed.json').exists())


if __name__ == '__main__':
    unittest.main()
