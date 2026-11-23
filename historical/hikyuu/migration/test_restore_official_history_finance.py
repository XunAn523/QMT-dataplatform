"""Restore guards and table targeting without a production database."""
import json
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

from import_official_history_finance_file import (
    ALLOWED_TABLES, send_rowbinary, target_signature,
)
import restore_official_history_finance as restore


class FakeDB:
    def __init__(self):
        self.queries = []
        self.writes = []

    def rows(self, sql):
        self.queries.append(sql)
        return []

    def request(self, sql, **kwargs):
        self.writes.append((sql, kwargs))


class RestoreTests(unittest.TestCase):
    def test_table_targeting_allows_only_reviewed_names(self):
        db = FakeDB()
        self.assertEqual(target_signature(db, 20260930, restore.SHADOW), {})
        self.assertIn('FROM hku_base.' + restore.SHADOW + ' WHERE file_date=20260930',
                      db.queries[0])
        self.assertEqual(target_signature(
            db, 20260930, 'historyfinance_repair_20261016'), {})
        self.assertIn('historyfinance_repair_20261016', ALLOWED_TABLES)
        with self.assertRaisesRegex(ValueError, 'Unexpected'):
            target_signature(db, 20260930, 'stock')
        with self.assertRaisesRegex(ValueError, 'Unexpected'):
            send_rowbinary(db, b'', 'q', table='stock')

    def test_preflight_never_creates_table_or_writes(self):
        db = FakeDB()
        with tempfile.TemporaryDirectory() as tmp:
            with (patch.object(restore, 'CONTROL', Path(tmp)),
                  patch.object(restore, 'check_schema'),
                  patch.object(restore, 'quiet_writers'),
                  patch.object(restore, 'table_meta', side_effect=[{'uuid': 'old'}, None]),
                  patch.object(restore, 'checked_source', return_value=[object()] * 303597),
                  patch.object(restore, 'target_groups', return_value={19911231: 303909}),
                  patch.object(restore, 'current_fingerprint', return_value={
                      'rows': 303909, 'city_sum': '1', 'sip_sum': '2'}),
                  patch.object(restore, 'durable_json') as save):
                report = restore.preflight(db, [({'filename': 'one.zip'}, {})])
            self.assertEqual(report['status'], 'RESTORE_PREFLIGHT_VERIFIED_NO_WRITES')
            self.assertFalse(report['production_writes'])
            self.assertEqual(report['current_rows'], 303909)
            self.assertEqual(save.call_args.args[1]['source_rows'], 303597)
            self.assertEqual(db.queries, [])

    def test_switch_refuses_second_attempt_before_any_database_action(self):
        db = FakeDB()
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            (folder / 'preflight.json').write_text(json.dumps({
                'status': 'RESTORE_PREFLIGHT_VERIFIED_NO_WRITES', 'production_writes': False}))
            (folder / 'build.json').write_text(json.dumps({
                'status': 'RESTORE_SHADOW_BUILT_AND_VERIFIED', 'production_writes': True}))
            (folder / 'switch-attempt.json').write_text('{}')
            with patch.object(restore, 'CONTROL', folder):
                with self.assertRaisesRegex(ValueError, 'already'):
                    restore.switch(db, [])
            self.assertEqual(db.queries, [])

    def test_switch_requires_full_match_and_keeps_old_uuid_as_backup(self):
        db = FakeDB()
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            fingerprint = {'rows': 2, 'city_sum': '1', 'sip_sum': '2'}
            (folder / 'preflight.json').write_text(json.dumps({
                'status': 'RESTORE_PREFLIGHT_VERIFIED_NO_WRITES',
                'production_writes': False, 'current_uuid': 'old',
                'current_rows': 2, 'current_fingerprint': fingerprint}))
            (folder / 'build.json').write_text(json.dumps({
                'status': 'RESTORE_SHADOW_BUILT_AND_VERIFIED',
                'production_writes': True, 'shadow_uuid': 'new'}))
            row = (20260930, 'SH600000', 20261015, b'values')
            with (patch.object(restore, 'CONTROL', folder),
                  patch.object(restore, 'EXPECTED_ROWS', 1),
                  patch.object(restore, 'check_schema'),
                  patch.object(restore, 'quiet_writers'),
                  patch.object(restore, 'current_fingerprint', return_value=fingerprint),
                  patch.object(restore, 'table_meta', side_effect=[
                      {'uuid': 'old'}, {'uuid': 'new'}, {'uuid': 'old'}]),
                  patch.object(restore, 'assert_shadow_schema', return_value={'uuid': 'new'}),
                  patch.object(restore, 'checked_source', return_value=[row]),
                  patch.object(restore, 'target_signature', return_value={'one': 1}),
                  patch.object(restore, 'source_signature', return_value={'one': 1}),
                  patch.object(restore, 'target_groups', side_effect=[
                      {20260930: 1}, {20260930: 1}, {0: 2}]),
                  patch.object(restore, 'durable_json')):
                result = restore.switch(db, [({'file_date': 20260930}, {})])
            self.assertEqual(result['status'], 'RESTORED_SQL_VERIFIED')
            self.assertEqual(result['backup_uuid'], 'old')
            self.assertEqual(db.writes[0][0],
                             'EXCHANGE TABLES hku_base.historyfinance AND '
                             'hku_base.historyfinance_restore_20261015')


if __name__ == '__main__':
    unittest.main()
