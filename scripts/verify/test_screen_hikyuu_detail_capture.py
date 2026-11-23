import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import screen_hikyuu_detail_capture as screen
from review_hikyuu_detail_mapping import canonical, sha


class DailyScreenTests(unittest.TestCase):
    def fixture(self, root, day=20261027):
        scope = [dict(market='SH', code='600030', kind='EQUITY', type=1)]
        plan = dict(day=day, scope=scope)
        digest = sha(canonical(plan))
        report = dict(plan_sha256=digest, day=day, status='TDX_DETAIL_MARKET_DAY_STUDIED_NO_WRITES',
                      production_writes=False, errors=[], planned_jobs=1, completed_jobs=1,
                      scope_by_kind={'EQUITY': 1})
        (root/'plan.json').write_bytes(canonical(plan))
        (root/'report.json').write_bytes(canonical(report))
        return digest, plan, report

    def test_completed_capture_is_date_and_hash_bound(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            digest, plan, report = self.fixture(root)
            self.assertEqual(set(screen.capture_scope(root, 20261027, digest)), {'SH600030'})
            with self.assertRaisesRegex(ValueError, 'requested date'):
                screen.capture_scope(root, 20261026, digest)
            with self.assertRaisesRegex(ValueError, 'requested date'):
                screen.capture_scope(root, 20261027, 'a'*64)
            report['completed_jobs'] = 0
            (root/'report.json').write_bytes(canonical(report))
            with self.assertRaisesRegex(ValueError, 'not complete'):
                screen.capture_scope(root, 20261027, digest)

    def test_incomplete_duplicate_and_kind_mismatch_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            digest, plan, report = self.fixture(root)
            report['scope_by_kind'] = {'INDEX': 1}
            (root/'report.json').write_bytes(canonical(report))
            with self.assertRaisesRegex(ValueError, 'kind counts'):
                screen.capture_scope(root, 20261027, digest)
            plan['scope'].append(plan['scope'][0])
            digest = sha(canonical(plan))
            report.update(plan_sha256=digest, scope_by_kind={'EQUITY': 2}, planned_jobs=2, completed_jobs=2)
            (root/'plan.json').write_bytes(canonical(plan))
            (root/'report.json').write_bytes(canonical(report))
            with self.assertRaisesRegex(ValueError, 'identity scope'):
                screen.capture_scope(root, 20261027, digest)

    def test_same_rules_apply_to_new_day_without_writes(self):
        payload = dict(DAY_reference=[dict(year=2026,month=10,day=27,open=10,high=10,low=10,close=10,vol=240,amount=240000)],
                       TIMELINE=[dict(price=10,vol=1) for _ in range(240)],
                       TRANSACTION=[dict(time='09:30',price=10,vol=120,buyorsell=8),dict(time='15:00',price=10,vol=120,buyorsell=8)])
        receipt = dict(kind='EQUITY', files={'payload.json.gz':'p'}, datasets={
            'TIMELINE':dict(flags=[],status='EXPECTED_240'), 'TRANSACTION':dict(flags=[],status='EMPTY_END_OBSERVED')})
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            digest, _, _ = self.fixture(root)
            with patch.object(screen,'verify_receipt',return_value=(receipt,payload)), \
                 patch.object(screen,'ordered_pages',return_value=payload['TRANSACTION']):
                report = screen.run(root,root,20261027,digest)
            rows = [json.loads(x) for x in (root/'screening.jsonl').read_text().splitlines()]
            self.assertEqual(len(rows),2)
            self.assertTrue(all(r['day']==20261027 and r['review_state']=='READY_FOR_TARGET_RECHECK' for r in rows))
            self.assertTrue(all(not r['publication_authorized'] for r in rows))
            self.assertFalse(report['production_writes'])
            self.assertEqual(report['network_requests'],0)
            self.assertEqual(report['screening_sha256'],sha((root/'screening.jsonl').read_bytes()))


if __name__ == '__main__': unittest.main()
