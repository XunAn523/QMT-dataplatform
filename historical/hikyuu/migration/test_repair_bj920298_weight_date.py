"""Exercise reviewed date repair, uncertain writes and automatic-run guard."""
import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import repair_bj920298_weight_date as module
from hikyuu_daily_recovery import assert_no_unresolved_writes
import run_hikyuu_daily_incremental as runner
import sync_hikyuu_daily_reference_updates as reference


def key(row):
    return row['market'], row['code'], row['date']


class DB:
    def __init__(self):
        self.data = {key(r): dict(r) for r in (module.OLD, module.PRIOR,
                    dict(module.OLD, market='BJ', code='920196', date=20261001))}
        self.writes = []
        self.fault = None

    def request(self, sql, **kwargs):
        self.writes.append(sql)
        if sql.startswith('INSERT '):
            row = json.loads(sql.split('\n')[1])
            self.data[key(row)] = row
            if self.fault == 'insert-response-lost':
                raise TimeoutError('lost insert response')
        else:
            if sql != module.delete_sql():
                raise AssertionError('unexpected deletion')
            del self.data[key(module.OLD)]
            if self.fault == 'delete-response-lost':
                raise TimeoutError('lost delete response')


class RepairTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=Path.cwd())
        self.root = Path(self.temp.name)
        self.db = DB()
        self.patches = [mock.patch.object(module, 'ROOT', self.root / 'weight-date-repair-bj920298-20261029'),
                        mock.patch.object(module, 'durable_json', side_effect=lambda p, v: p.write_text(json.dumps(v), encoding='utf-8')),
                        mock.patch.object(module, 'CONTROL', self.root),
                        mock.patch.object(module, 'native_source', return_value=([], {key(module.NEW):module.NEW})),
                        mock.patch.object(module, 'table_metadata', return_value={'stkweight': {'uuid':'fixed'}}),
                        mock.patch.object(module, 'snapshot', side_effect=lambda db: copy.deepcopy(db.data))]
        for patch in self.patches:
            patch.start()

    def tearDown(self):
        for patch in reversed(self.patches):
            patch.stop()
        self.temp.cleanup()

    def test_preflight_then_publish_preserves_other_events_and_backup(self):
        before = copy.deepcopy(self.db.data)
        self.assertFalse(module.repair(self.db)['production_writes'])
        self.assertEqual(self.db.writes, [])
        result = module.repair(self.db, True)
        self.assertEqual(result['status'], module.SUCCESS)
        expected = dict(before)
        del expected[key(module.OLD)]
        expected[key(module.NEW)] = module.NEW
        self.assertEqual(self.db.data, expected)
        self.assertEqual(len(self.db.writes), 2)
        backup = [json.loads(x) for x in (module.ROOT / 'before.jsonl').read_text().splitlines()]
        self.assertIn(module.OLD, backup)
        assert_no_unresolved_writes(self.root)
        with self.assertRaisesRegex(ValueError, 'already attempted'):
            module.repair(self.db, True)
        self.assertEqual(len(self.db.writes), 2)

    def test_changed_old_value_or_existing_new_date_blocks_before_writes(self):
        self.db.data[key(module.OLD)]['bonus'] = 1
        with self.assertRaisesRegex(ValueError, 'no longer match'):
            module.repair(self.db, True)
        self.assertEqual(self.db.writes, [])
        self.db = DB()
        self.db.data[key(module.NEW)] = module.NEW
        with self.assertRaisesRegex(ValueError, 'no longer match'):
            module.repair(self.db, True)
        self.assertEqual(self.db.writes, [])

    def test_source_change_blocks_before_writes(self):
        with mock.patch.object(module, 'native_source', side_effect=ValueError('TDX changed')):
            with self.assertRaisesRegex(ValueError, 'TDX changed'):
                module.repair(self.db, True)
        self.assertEqual(self.db.writes, [])

    def test_uncertain_insert_blocks_delete_and_automatic_restarts(self):
        self.db.fault = 'insert-response-lost'
        with self.assertRaises(TimeoutError):
            module.repair(self.db, True)
        self.assertIn(key(module.OLD), self.db.data)
        self.assertIn(key(module.NEW), self.db.data)
        self.assertEqual(len(self.db.writes), 1)
        with self.assertRaisesRegex(ValueError, 'Unresolved'):
            assert_no_unresolved_writes(self.root)
        with self.assertRaisesRegex(ValueError, 'already attempted'):
            module.repair(self.db, True)

    def test_uncertain_delete_still_blocks_until_reviewed(self):
        self.db.fault = 'delete-response-lost'
        with self.assertRaises(TimeoutError):
            module.repair(self.db, True)
        with self.assertRaisesRegex(ValueError, 'Unresolved'):
            assert_no_unresolved_writes(self.root)
        self.assertNotIn(key(module.OLD), self.db.data)
        self.assertEqual(len(self.db.writes), 2)

    def test_concurrent_target_change_blocks_before_first_write(self):
        before = copy.deepcopy(self.db.data)
        with mock.patch.object(module, 'snapshot', side_effect=[before, {}]):
            with self.assertRaisesRegex(ValueError, 'changed during'):
                module.repair(self.db, True)
        self.assertEqual(self.db.writes, [])

    def test_intermediate_mismatch_never_deletes_old(self):
        before = copy.deepcopy(self.db.data)
        with mock.patch.object(module, 'snapshot', side_effect=[before, before, {}]):
            with self.assertRaisesRegex(ValueError, 'insert verification failed'):
                module.repair(self.db, True)
        self.assertIn(key(module.OLD), self.db.data)
        self.assertEqual(len(self.db.writes), 1)

    def test_report_error_keeps_identity_and_directory_through_runner(self):
        report = dict(market='SZ', extra_target_rows=1,
                      extra_examples=[['SZ', '300843', 20261013]],
                      report_directory='/evidence/weight-sz')
        with self.assertRaises(ValueError) as caught:
            reference.validate_weight_report(report)
        self.assertIn('300843', str(caught.exception))
        self.assertEqual(caught.exception.report_directory, report['report_directory'])
        with mock.patch.object(runner, 'reference_writer_lock'), \
                mock.patch.object(runner, 'auth_and_db', return_value=({}, self.db)), \
                mock.patch.object(runner, 'preflight_reference_updates', side_effect=caught.exception):
            with self.assertRaises(runner.DailyStageError) as failure:
                runner.sync_reference_updates()
        self.assertFalse(failure.exception.report['production_writes'])
        self.assertEqual(failure.exception.report['report_directory'], report['report_directory'])


if __name__ == '__main__':
    unittest.main()
