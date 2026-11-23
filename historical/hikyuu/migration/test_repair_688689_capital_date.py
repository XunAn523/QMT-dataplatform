import copy
from contextlib import ExitStack
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
import repair_688689_capital_date as m


RAW = [dict(year=2026, month=10, day=30, category=5,
            panqianliutong=14490.8037109375, panhouliutong=14496.0146484375,
            qianzongguben=14490.8037109375, houzongguben=14496.0146484375)]


class RepairTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        root = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.root = root
        self.rows = {m.OLD_KEY: dict(m.OLD), ('SZ', '000001', 20260101): dict(m.OLD, market='SZ', code='000001', date=20260101)}
        self.ops = []
        self.db = Mock()
        self.db.request.side_effect = self.delete
        for name, value in [('ROOT', root), ('STATE', root / 'state.json')]:
            self.stack.enter_context(patch.object(m, name, value))
        for name in ['assert_no_unresolved_writes', 'assert_repair_clear']:
            self.stack.enter_context(patch.object(m, name))
        self.stack.enter_context(patch.object(m, 'table_metadata', return_value={'uuid': 'same'}))
        self.stack.enter_context(patch.object(m, 'capture', return_value=RAW))
        self.stack.enter_context(patch.object(m, 'durable_json', side_effect=lambda p, d: p.write_text(json.dumps(d))))
        self.stack.enter_context(patch.object(m, 'snapshot', side_effect=lambda db: copy.deepcopy(self.rows)))
        self.stack.enter_context(patch.object(m, 'insert_json', side_effect=self.insert))

    def insert(self, db, table, fields, rows, query_id):
        self.ops.append('insert')
        for r in rows:
            self.rows[(r['market'], r['code'], r['date'])] = dict(r)

    def delete(self, sql, **kwargs):
        self.ops.append('delete')
        key = m.OLD_KEY if 'date=20260930 ' in sql else m.NEW_KEY
        self.assertEqual(sql, m.delete_sql(self.rows[key]))
        del self.rows[key]

    def test_preflight_never_writes(self):
        self.assertFalse(m.repair(self.db)['production_writes'])
        self.assertEqual(self.ops, [])
        self.assertTrue((self.root / 'before.jsonl').exists())

    def test_apply_and_restore_preserve_unrelated_rows(self):
        original = copy.deepcopy(self.rows)
        self.assertEqual(m.repair(self.db, execute=True)['status'], 'VERIFIED')
        self.assertEqual(self.ops, ['insert', 'delete'])
        self.assertNotIn(m.OLD_KEY, self.rows)
        extra = ('SH', '600000', 20261031)
        self.rows[extra] = dict(m.NEW, code='600000', date=20261031)
        original[extra] = self.rows[extra]
        result = m.repair(self.db, execute=True, restore=True)
        self.assertEqual(result['status'], 'RESTORED_REQUIRES_REVIEW')
        self.assertEqual(self.rows, original)

    def test_bad_insert_never_deletes_and_keeps_pending(self):
        with patch.object(m, 'insert_json'):
            with self.assertRaisesRegex(ValueError, 'insert failed'):
                m.repair(self.db, execute=True)
        self.db.request.assert_not_called()
        self.assertEqual(json.loads((self.root / 'state.json').read_text())['status'], 'PENDING')
        with self.assertRaisesRegex(ValueError, 'Attempt already'):
            m.repair(self.db, execute=True)
        self.assertEqual(m.repair(self.db, execute=True, restore=True)['status'], 'RESTORED_REQUIRES_REVIEW')

    def test_unreviewed_live_value_refused(self):
        self.rows[m.OLD_KEY]['bonus'] = 1
        with self.assertRaisesRegex(ValueError, 'precondition'):
            m.repair(self.db, execute=True)
        self.assertEqual(self.ops, [])

    def test_raw_evidence_guards(self):
        m.validate_raw(RAW)
        for field, value in [('category', 1), ('fenhong', 1), ('houzongguben', 1), ('day', 29)]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                m.validate_raw([dict(RAW[0], **{field: value})])
        with self.assertRaises(ValueError):
            m.validate_raw(RAW + [dict(RAW[0], month=9)])
        with self.assertRaises(ValueError):
            m.delete_sql(dict(m.OLD, bonus=1))


if __name__ == '__main__':
    unittest.main()
