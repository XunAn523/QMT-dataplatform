import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import cleanup_hikyuu_migration_auxiliaries as target


class FakeDB:
    def __init__(self):
        self.tables = {
            name: {'uuid': name + '-uuid', 'engine': 'MergeTree', 'rows': rows}
            for name, rows in zip(target.TARGETS, (303909, 303597, 3728732))
        }
        self.writes = []

    def rows(self, sql, target_scan=False):
        if sql.startswith('SELECT database,name,engine,uuid FROM system.tables'):
            return [
                {'database': name.split('.')[0], 'name': name.split('.')[1],
                 'engine': row['engine'], 'uuid': row['uuid']}
                for name, row in sorted(self.tables.items())]
        if sql.startswith('SELECT count() AS rows FROM '):
            name = sql.rsplit(' ', 1)[1]
            return [{'rows': self.tables[name]['rows']}]
        if 'FROM system.tables WHERE database IN' in sql:
            return []
        if 'FROM system.processes' in sql or 'FROM system.mutations' in sql:
            return []
        raise AssertionError(sql)

    def request(self, sql, write=False, query_id=None, target_scan=False):
        if not write or not sql.startswith('DROP TABLE ') or not sql.endswith(' SYNC'):
            raise AssertionError(sql)
        name = sql[len('DROP TABLE '):-len(' SYNC')]
        self.writes.append(name)
        del self.tables[name]
        return ''


def expected(db):
    return {
        name: {'uuid': row['uuid'], 'rows': row['rows']}
        for name, row in db.tables.items()}


def write_json(path, value):
    path.write_text(json.dumps(value), encoding='utf-8')


class FinalAuxiliaryCleanupTest(unittest.TestCase):
    def test_normalizes_cross_account_report_shape(self):
        final = {'table_rows': {'hku_data.day_k': 6}}
        cross = {'tables': {'hku_data.day_k': [
            {'market': 'BJ', 'rows': 1},
            {'market': 'SH', 'rows': 2},
            {'market': 'SZ', 'rows': 3},
        ]}}
        self.assertEqual(target.report_table_rows(final),
                         target.report_table_rows(cross))

    def test_validate_inventory_rejects_uuid_drift(self):
        db = FakeDB()
        pinned = expected(db)
        db.tables[target.TARGETS[0]]['uuid'] = 'changed'
        with self.assertRaisesRegex(ValueError, 'identity changed'):
            target.validate_inventory(db, pinned, allow_absent=False)

    def test_preflight_pins_only_allowlisted_tables(self):
        db = FakeDB()
        with TemporaryDirectory() as temp:
            control = Path(temp) / 'control'
            output = Path(temp) / 'output'
            control.mkdir()
            output.mkdir()
            with patch.object(target, 'CONTROL', control), \
                    patch.object(target, 'validate_acceptance',
                                 return_value={'final_audit': 'x'}), \
                    patch.object(target, 'expected_targets', return_value=expected(db)), \
                    patch.object(target, 'durable_json', side_effect=write_json):
                report = target.preflight(db, output)
        self.assertEqual(report['status'],
                         'HIKYUU_FINAL_AUXILIARY_CLEANUP_PREFLIGHT_VERIFIED_NO_WRITES')
        self.assertEqual([row['table'] for row in report['targets']],
                         list(target.TARGETS))
        self.assertEqual(db.writes, [])

    def test_cleanup_drops_exact_targets_and_is_resumable(self):
        db = FakeDB()
        with TemporaryDirectory() as temp:
            control = Path(temp) / 'control'
            output = Path(temp) / 'output'
            control.mkdir()
            output.mkdir()
            pinned = expected(db)
            plan_payload = {
                'targets': [
                    {'table': name, 'uuid': pinned[name]['uuid'],
                     'rows': pinned[name]['rows']}
                    for name in target.TARGETS],
                'acceptance_reports': {'final_audit': 'x'},
            }
            plan = {
                'status': 'HIKYUU_FINAL_AUXILIARY_CLEANUP_PREFLIGHT_VERIFIED_NO_WRITES',
                'production_writes': False,
                **plan_payload,
                'plan_sha256': target.plan_sha256(plan_payload),
            }
            (control / 'preflight.json').write_text(json.dumps(plan))
            with patch.object(target, 'CONTROL', control), \
                    patch.object(target, 'expected_targets', return_value=pinned), \
                    patch.object(target, 'validate_acceptance',
                                 return_value=plan_payload['acceptance_reports']), \
                    patch.object(target, 'durable_json', side_effect=write_json):
                report = target.cleanup(db, output)
                again = target.cleanup(db, output)
        self.assertEqual(report['status'], 'HIKYUU_FINAL_AUXILIARIES_CLEANED')
        self.assertEqual(db.writes, list(target.TARGETS))
        self.assertEqual(again['status'],
                         'HIKYUU_FINAL_AUXILIARIES_ALREADY_CLEANED_VERIFIED')
        self.assertFalse(again['database_writes_this_run'])

    def test_cleanup_rejects_unplanned_absence_before_attempt(self):
        db = FakeDB()
        pinned = expected(db)
        del db.tables[target.TARGETS[0]]
        with TemporaryDirectory() as temp:
            control = Path(temp)
            payload = {
                'targets': [
                    {'table': name, 'uuid': pinned[name]['uuid'],
                     'rows': pinned[name]['rows']}
                    for name in target.TARGETS],
                'acceptance_reports': {'final_audit': 'x'},
            }
            plan = {
                'status': 'HIKYUU_FINAL_AUXILIARY_CLEANUP_PREFLIGHT_VERIFIED_NO_WRITES',
                'production_writes': False, **payload,
                'plan_sha256': target.plan_sha256(payload),
            }
            (control / 'preflight.json').write_text(json.dumps(plan))
            with patch.object(target, 'CONTROL', control), \
                    patch.object(target, 'validate_acceptance',
                                 return_value=payload['acceptance_reports']):
                with self.assertRaisesRegex(ValueError, 'disappeared'):
                    target.cleanup(db, control)


if __name__ == '__main__':
    unittest.main()
