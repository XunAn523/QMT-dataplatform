import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock
import repair_reviewed_suogu as module
from reviewed_weight_rules import RULES, correct, assert_repair_clear


class RepairTests(unittest.TestCase):
    def setup_plan(self, folder):
        before = {}
        for key, rule in RULES.items():
            row = dict(zip(module.FIELDS, [*key, 0, 0, 0, 0, 0, 100, 80, rule['old']]))
            before[key] = row
        desired = {k: correct(r) for k, r in before.items()}
        plan = dict(metadata={'id': 'same'}, changes=[dict(before=before[k], after=desired[k]) for k in before])
        return plan, before, desired

    def test_apply_verifies_entire_table_and_only_updates_suogu(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            plan, before, desired = self.setup_plan(folder)
            db = mock.Mock()
            with mock.patch.object(module, 'read_plan', return_value=(folder, plan, before)), \
                 mock.patch.object(module, 'snapshot', side_effect=[before, desired]), \
                 mock.patch.object(module, 'table_metadata', return_value=plan['metadata']), \
                 mock.patch.object(module, 'assert_no_unresolved_writes'), \
                 mock.patch.object(module, 'CONTROL', folder), \
                 mock.patch.object(module, 'STATE', folder / 'reviewed-weight-repair-state.json'), \
                 mock.patch.object(module, 'durable_json', side_effect=lambda p, d: p.write_text(json.dumps(d))):
                result = module.apply(db, folder)
                self.assertEqual(result['status'], 'VERIFIED')
                self.assertEqual(db.request.call_count, 2)
                for call in db.request.call_args_list:
                    sql = call.args[0]
                    self.assertIn('UPDATE suogu=0.0 WHERE', sql)
                    self.assertNotIn('freeCount=', sql)
                assert_repair_clear(folder)

    def test_verification_failure_keeps_daily_blocked(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            plan, before, desired = self.setup_plan(folder)
            with mock.patch.object(module, 'read_plan', return_value=(folder, plan, before)), \
                 mock.patch.object(module, 'snapshot', side_effect=[before, before]), \
                 mock.patch.object(module, 'table_metadata', return_value=plan['metadata']), \
                 mock.patch.object(module, 'assert_no_unresolved_writes'), \
                 mock.patch.object(module, 'CONTROL', folder), \
                 mock.patch.object(module, 'STATE', folder / 'reviewed-weight-repair-state.json'), \
                 mock.patch.object(module, 'durable_json', side_effect=lambda p, d: p.write_text(json.dumps(d))):
                with self.assertRaisesRegex(ValueError, 'verification failed'):
                    module.apply(mock.Mock(), folder)
                with self.assertRaisesRegex(ValueError, 'resolution'):
                    assert_repair_clear(folder)

    def test_restore_preserves_later_unrelated_rows_and_blocks_daily(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            plan, backup, live = self.setup_plan(folder)
            extra_key = ('SH', '600000', 20261031)
            live[extra_key] = dict(next(iter(live.values())), market='SH', code='600000', date=20261031)
            wanted = dict(live, **{})
            wanted.update(backup)
            (folder / 'apply-attempt.json').write_text('{}')
            with mock.patch.object(module, 'read_plan', return_value=(folder, plan, backup)), \
                 mock.patch.object(module, 'snapshot', side_effect=[live, wanted]), \
                 mock.patch.object(module, 'table_metadata', return_value=plan['metadata']), \
                 mock.patch.object(module, 'assert_no_unresolved_writes'), \
                 mock.patch.object(module, 'CONTROL', folder), \
                 mock.patch.object(module, 'STATE', folder / 'reviewed-weight-repair-state.json'), \
                 mock.patch.object(module, 'durable_json', side_effect=lambda p, d: p.write_text(json.dumps(d))):
                result = module.apply(mock.Mock(), folder, restore=True)
                self.assertEqual(result['status'], 'RESTORED_REQUIRES_REVIEW')
                with self.assertRaises(ValueError):
                    assert_repair_clear(folder)


if __name__ == '__main__':
    unittest.main()
