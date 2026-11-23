import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest.delete_verified_cold_backups import TARGETS, drop_one, validate_evidence, validate_item, validate_plan


class DeleteBackupTests(unittest.TestCase):
    def plan(self):
        return dict(status='BACKUP_CLEANUP_PLAN_VERIFIED_NO_DELETIONS', production_writes=False,
                    original_deleted=False, tables=[dict(database=db, live=name,
                    backup=name + '_cold_copy_20261102', live_uuid='new', backup_uuid='old')
                    for db, name in TARGETS])

    def test_plan_requires_exact_approved_inventory(self):
        plan = self.plan()
        validate_plan(plan)
        for invalid in (dict(plan, tables=plan['tables'][:-1]),
                        dict(plan, original_deleted=True),
                        dict(plan, tables=plan['tables'][:-1] + [plan['tables'][0]])):
            with self.assertRaises(ValueError):
                validate_plan(invalid)
        bad = self.plan()
        bad['tables'][0]['backup'] = bad['tables'][0]['live']
        with self.assertRaises(ValueError):
            validate_plan(bad)

    @patch('historical.hikyuu.ingest.delete_verified_cold_backups.durable_json',
           side_effect=lambda path, value: path.write_text(json.dumps(value), encoding='utf-8'))
    @patch('historical.hikyuu.ingest.delete_verified_cold_backups.table_info',
           return_value=dict(uuid='new', data_paths=['/cold/clickhouse/store/store/new/']))
    def test_only_backup_is_dropped_and_lost_response_is_journaled(self, _meta, _durable):
        item = dict(database='hku_data', live='day_k', backup='day_k_cold_copy_20261102',
                    live_uuid='new', backup_uuid='old', backup_active_bytes=42)

        class FakeDB:
            def __init__(self, fail=False):
                self.fail, self.writes = fail, []
            def request(self, sql, *, write, query_id):
                self.writes.append(sql)
                if self.fail:
                    raise TimeoutError('response lost')
            def rows(self, sql):
                return []

        for fail in (False, True):
            with self.subTest(fail=fail), tempfile.TemporaryDirectory() as tmp:
                db, root = FakeDB(fail), Path(tmp)
                if fail:
                    with self.assertRaises(TimeoutError):
                        drop_one(db, item, root)
                else:
                    result = drop_one(db, item, root)
                    self.assertEqual(result['table'], 'hku_data.day_k_cold_copy_20261102')
                self.assertEqual(db.writes, ['DROP TABLE `hku_data`.`day_k_cold_copy_20261102` SYNC'])
                attempt = json.loads((root / 'current-attempt.json').read_text())
                self.assertEqual(attempt['status'], 'DROP_REQUESTED' if fail else 'BACKUP_DELETED_AND_LIVE_IDENTITY_VERIFIED')

    def test_drop_refuses_a_live_or_unrelated_table(self):
        class FakeDB:
            def request(self, *args, **kwargs):
                self.fail('A write was unexpectedly attempted')
        item = dict(database='hku_data', live='day_k', backup='day_k')
        with tempfile.TemporaryDirectory() as tmp, self.assertRaises(ValueError):
            drop_one(FakeDB(), item, Path(tmp))

    def test_evidence_must_match_the_original_verified_fingerprint(self):
        prefix = 'historical.hikyuu.ingest.delete_verified_cold_backups.'
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_dir = root / 'day_k_cold_copy_20261102'
            switch_dir = root / 'day_k_cold_switch_20261102'
            copy_dir.mkdir()
            switch_dir.mkdir()
            copy = dict(status='COLD_DAY_COPY_FINGERPRINT_VERIFIED', source=dict(uuid='old'),
                        copy_uuid='new', source_after=[dict(rows=42, checksum='verified')])
            switch = dict(status='COLD_DAY_SWITCH_CLIENT_VERIFIED', original_deleted=False)
            (copy_dir / 'state.json').write_text(json.dumps(copy), encoding='utf-8')
            (switch_dir / 'state.json').write_text(json.dumps(switch), encoding='utf-8')
            item = dict(database='hku_data', live='day_k', live_uuid='new', backup_uuid='old',
                        backup_fingerprint=copy['source_after'])
            with patch(prefix + 'BASE', root):
                validate_evidence(item)
                item['backup_fingerprint'] = [dict(rows=42, checksum='changed')]
                with self.assertRaises(ValueError):
                    validate_evidence(item)

    def test_preflight_refuses_changed_parts_dependencies_and_detached_data(self):
        item = dict(database='hku_data', live='day_k', backup='day_k_cold_copy_20261102',
                    live_uuid='new', backup_uuid='old', backup_parts=[dict(name='part', checksum='a')])
        hot = dict(uuid='old', data_paths=['/var/lib/clickhouse/store/old/'], engine='MergeTree',
                   engine_full='MergeTree', partition_key='market', sorting_key='code', primary_key='code')
        cold = dict(hot, uuid='new', data_paths=['/cold/clickhouse/store/store/new/'],
                    engine_full="MergeTree SETTINGS disk = 'cold_hdd'")

        class FakeDB:
            def __init__(self, detached=0, dependencies=None):
                self.detached, self.dependencies = detached, dependencies or []
            def rows(self, sql):
                if 'system.detached_parts' in sql:
                    return [dict(rows=self.detached)]
                if 'system.tables' in sql:
                    return [dict(dependencies_database=[], dependencies_table=self.dependencies)]
                raise AssertionError(sql)

        prefix = 'historical.hikyuu.ingest.delete_verified_cold_backups.'
        def metadata(_db, _database, name):
            return hot if name.endswith('_cold_copy_20261102') else cold
        def disks(_db, _database, name):
            return [dict(disk_name='default' if name.endswith('_cold_copy_20261102') else 'cold_hdd')]
        with patch(prefix + 'table_info', side_effect=metadata), patch(prefix + 'table_parts', side_effect=disks), \
             patch(prefix + 'table_columns', return_value=[dict(name='code', type='String')]), \
             patch(prefix + 'active_parts', return_value=item['backup_parts']), \
             patch(prefix + 'dependent_views', return_value=[]), patch(prefix + 'quiet_table'):
            validate_item(FakeDB(), item)
            with self.assertRaises(ValueError):
                validate_item(FakeDB(detached=1), item)
            with self.assertRaises(ValueError):
                validate_item(FakeDB(dependencies=['some_view']), item)
            with patch(prefix + 'active_parts', return_value=[dict(name='changed', checksum='b')]):
                with self.assertRaises(ValueError):
                    validate_item(FakeDB(), item)


if __name__ == '__main__':
    unittest.main()
