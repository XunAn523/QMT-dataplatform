import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from historical.hikyuu.ingest import publish_terminal_minute_chunk as m
from historical.hikyuu.ingest.test_preflight_terminal_minute import row


class ChunkPublishTests(unittest.TestCase):
    def setUp(self):
        self.raw = b'source_index,time,open,high,low,close,volume,amount\n'
        self.bundle = dict(code='600519.SH', start='20240301', end='20240306')
        self.manifest = dict(raw_sha256=hashlib.sha256(self.raw).hexdigest(),
                             candidate={'encoding_loss_rows': 0})
        self.first = dict(status='FIRST_TERMINAL_MINUTE_PUBLISHED_VERIFIED',
                          production_writes=True, client_readback=True)
        self.snap = dict(table={'uuid': 'one'}, columns=[], rows=[row(date=1)])
        self.after = dict(self.snap, rows=[row(date=1), row(date=2)])

    @staticmethod
    def save(path, data):
        path.write_text(json.dumps(data))

    def test_partial_matching_target_inserts_only_missing_then_replay_is_noop(self):
        db = Mock()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/'1m-raw.csv').write_bytes(self.raw)
            with patch.object(m, 'load_chunk', return_value=(self.bundle, self.manifest, [row(1), row(2)])), \
                 patch.object(m, 'target_snapshot', side_effect=[self.snap, self.snap, self.after, self.after]), \
                 patch.object(m, 'durable_json', side_effect=self.save):
                receipt = m.publish(db, root, 'hash', {'600519.SH'}, self.first, root/'control')
                self.assertEqual(receipt['inserted_rows'], 1)
                sql = db.request.call_args.args[0]
                self.assertIn('"date": 2', sql)
                self.assertNotIn('"date": 1', sql)
                replay = m.publish(db, root, 'hash', {'600519.SH'}, self.first, root/'control')
                self.assertTrue(replay['replay'])
                self.assertFalse(replay['production_writes'])
                db.request.assert_called_once()

    def test_opening_gap_is_recorded_but_available_source_is_published(self):
        from datetime import datetime, timedelta, timezone
        from historical.hikyuu.ingest.prepare_terminal_sample import convert
        stamp = '20240306095400'
        epoch = int(datetime(2024, 3, 6, 9, 54, tzinfo=timezone(timedelta(hours=8))).timestamp())
        raw_row = dict(source_index=stamp, time=str(epoch * 1000), open='12.17', high='12.17',
                       low='12.17', close='12.17', volume='1', amount='1217')
        csv_payload = ('source_index,time,open,high,low,close,volume,amount\n'
            + ','.join(raw_row[key] for key in ('source_index', 'time', 'open', 'high', 'low', 'close', 'volume', 'amount')) + '\n').encode()
        candidate, _ = convert(raw_row, '600519.SH', '1m', '20240306')
        manifest = dict(raw_sha256=hashlib.sha256(csv_payload).hexdigest(), candidate={'encoding_loss_rows': 0})
        before = dict(table={'uuid': 'one'}, columns=[], rows=[])
        after = dict(before, rows=[candidate])
        db = Mock()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/'1m-raw.csv').write_bytes(csv_payload)
            with patch.object(m, 'load_chunk', return_value=(self.bundle, manifest, [candidate])), \
                 patch.object(m, 'target_snapshot', side_effect=[before, before, after]), \
                 patch.object(m, 'durable_json', side_effect=self.save):
                receipt = m.publish(db, root, 'hash', {'600519.SH'}, self.first, root/'control')
            quality = json.loads((root/'control'/'source-quality.json').read_text())
            self.assertEqual(receipt['inserted_rows'], 1)
            self.assertEqual(quality['opening_gap_diagnostic']['cases'][0]['candidate_missing_minutes'], 24)
            db.request.assert_called_once()

    def test_conflict_prevents_any_write(self):
        db = Mock()
        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(m, 'load_chunk', return_value=(self.bundle, self.manifest, [row(1, close=9)])), \
             patch.object(m, 'target_snapshot', return_value=self.snap):
            with self.assertRaisesRegex(ValueError, 'conflicts'):
                m.publish(db, Path(tmp), 'hash', {'600519.SH'}, self.first, Path(tmp)/'control')
        db.request.assert_not_called()

    def test_lost_response_cannot_be_blindly_retried(self):
        db = Mock()
        db.request.side_effect = TimeoutError('unknown')
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/'1m-raw.csv').write_bytes(self.raw)
            with patch.object(m, 'load_chunk', return_value=(self.bundle, self.manifest, [row(2)])), \
                 patch.object(m, 'target_snapshot', return_value=self.snap), \
                 patch.object(m, 'durable_json', side_effect=self.save):
                with self.assertRaises(TimeoutError):
                    m.publish(db, root, 'hash', {'600519.SH'}, self.first, root/'control')
                with self.assertRaisesRegex(ValueError, 'reconciliation'):
                    m.publish(db, root, 'hash', {'600519.SH'}, self.first, root/'control')
                db.request.assert_called_once()

    def test_empty_source_never_acknowledges_completeness(self):
        db = Mock()
        with tempfile.TemporaryDirectory() as tmp, patch.object(m, 'load_chunk', return_value=(self.bundle, self.manifest, [])):
            receipt = m.publish(db, Path(tmp), 'hash', {'600519.SH'}, self.first, Path(tmp)/'control')
            self.assertEqual(receipt['status'], 'EMPTY_SOURCE_UNRESOLVED')
        db.request.assert_not_called()


if __name__ == '__main__':
    unittest.main()
