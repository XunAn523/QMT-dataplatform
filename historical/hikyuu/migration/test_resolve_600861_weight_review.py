import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import resolve_600861_weight_review as module
import weight_review_ledger as ledger


class ResolveReviewTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.path = self.root / 'ledger.json'
        self.state = ledger.empty()
        self.state['legacy_suogu'][module.IDENTITY] = dict(
            key=module.KEY, first_seen='t1', first_row=module.OLD, last_seen='t1',
            latest_row=module.OLD, evidence='/original', status='ADJUSTMENT_REQUIRES_REVIEW')
        self.state['legacy_suogu']['SH.600000.20200101'] = dict(
            key=['SH', '600000', 20200101], status='ADJUSTMENT_REQUIRES_REVIEW')
        self.current = copy.deepcopy(self.state)
        self.write_envelope()
        self.proof = dict(repair_plan_sha256='a' * 64, repair_receipt_sha256='b' * 64,
                          rehearsal_sha256='c' * 64, rule_sha256='d' * 64)
        self.db = Mock()
        patches = [
            patch.object(module, 'ROOT', self.root / 'plans'),
            patch.object(module, 'evidence', return_value=self.proof),
            patch.object(module, 'runtime_hashes', return_value={'guard.py': 'e' * 64}),
            patch.object(module, 'live_row', return_value=module.NEW),
            patch.object(ledger, 'PATH', self.path),
            patch.object(ledger, 'load', side_effect=lambda: copy.deepcopy(self.current)),
            patch.object(ledger, 'save', side_effect=self.save),
            patch.object(module, 'durable_json', side_effect=lambda p, v: p.write_text(json.dumps(v), encoding='utf-8')),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)

    def write_envelope(self):
        self.path.write_text(json.dumps({'data': self.current, 'sha256': ledger.digest(self.current)}), encoding='utf-8')

    def save(self, value):
        self.current = copy.deepcopy(value)
        self.write_envelope()

    def make_plan(self):
        result = module.prepare(self.db)
        self.assertEqual(result['status'], 'RESOLUTION_PREPARED_NO_WRITES')
        self.assertFalse(result['database_writes'] if 'database_writes' in result else result['production_writes'])
        self.assertFalse(result['ledger_writes'])
        return Path(result['plan_directory'])

    def test_apply_and_rollback_preserve_other_ledger_entries(self):
        plan = self.make_plan()
        result = module.apply(self.db, plan)
        self.assertEqual(result['status'], 'RESOLUTION_VERIFIED')
        self.assertFalse(result['database_writes'])
        self.assertEqual(self.current['legacy_suogu']['SH.600000.20200101'],
                         self.state['legacy_suogu']['SH.600000.20200101'])
        self.assertFalse(ledger.quality_for(self.current, 'SH.600861')['adjustment_review_required'])
        self.assertFalse(ledger.quality_for(self.current, 'SH.600861')['full_adjustment_acceptance'])
        with self.assertRaisesRegex(ValueError, 'attempt exists'):
            module.apply(self.db, plan)
        self.current['change_events']['new'] = {'preserved': True}
        result = module.apply(self.db, plan, rollback=True)
        self.assertEqual(result['status'], 'REOPENED_REQUIRES_REVIEW')
        self.assertEqual(self.current['change_events']['new'], {'preserved': True})
        self.assertTrue(ledger.quality_for(self.current, 'SH.600861')['adjustment_review_required'])

    def test_stale_ledger_and_changed_live_target_are_rejected_before_write(self):
        plan = self.make_plan()
        self.current['change_events']['changed'] = {'untouched': True}
        with self.assertRaisesRegex(ValueError, 'ledger changed'):
            module.apply(self.db, plan)
        self.assertFalse((plan / 'apply-attempt.json').exists())
        with patch.object(module, 'live_row', side_effect=ValueError('live changed')):
            with self.assertRaisesRegex(ValueError, 'live changed'):
                module.apply(self.db, plan)
        self.assertFalse((plan / 'apply-attempt.json').exists())

    def test_interrupted_save_preserves_attempt_and_blocks_replay(self):
        plan = self.make_plan()
        with patch.object(ledger, 'save', side_effect=TimeoutError('uncertain')):
            with self.assertRaises(TimeoutError):
                module.apply(self.db, plan)
        self.assertEqual(json.loads((plan / 'apply-attempt.json').read_text())['status'], 'PENDING_DO_NOT_RERUN')
        with self.assertRaisesRegex(ValueError, 'attempt exists'):
            module.apply(self.db, plan)

    def test_changed_evidence_blocks_plan(self):
        plan = self.make_plan()
        with patch.object(module, 'evidence', return_value=dict(self.proof, rehearsal_sha256='e' * 64)):
            with self.assertRaisesRegex(ValueError, 'evidence changed'):
                module.apply(self.db, plan)
        self.assertFalse((plan / 'apply-attempt.json').exists())

    def test_changed_runtime_blocks_plan(self):
        plan = self.make_plan()
        with patch.object(module, 'runtime_hashes', return_value={'guard.py': 'f' * 64}):
            with self.assertRaisesRegex(ValueError, 'safety code changed'):
                module.apply(self.db, plan)
        self.assertFalse((plan / 'apply-attempt.json').exists())


class EvidenceTests(unittest.TestCase):
    def test_runtime_rejects_a_changed_lock_dependency(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            local, installed = root / 'local', root / 'installed'
            local.mkdir()
            installed.mkdir()
            (local / 'guard.py').write_bytes(b'same')
            (installed / 'guard.py').write_bytes(b'same')
            with patch.object(module, '__file__', str(local / 'resolution.py')), \
                 patch.object(module, 'PRODUCTION_CODE', installed), \
                 patch.object(module, 'DEPENDENCIES', ('guard.py',)):
                self.assertEqual(module.runtime_hashes()['guard.py'], module.sha(b'same'))
                (installed / 'guard.py').write_bytes(b'changed')
                with self.assertRaisesRegex(ValueError, 'safety code differ'):
                    module.runtime_hashes()

    def test_exact_repair_and_rehearsal_evidence_are_required(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            repair = root / 'repair'
            repair.mkdir()
            rehearsal = root / 'rehearsal.json'
            rehearsal.write_text(json.dumps(dict(status='REFORM_PATCH_REHEARSED',
                production_writes=False, scratch_removed=True, reform=dict(
                    patched_event_matches=True, raw_roundtrip_passed=True,
                    other_weight_fields_preserved=True, change=dict(before=module.OLD, after=module.NEW)))))
            backup = b'weight-backup'
            (repair / 'before.jsonl').write_bytes(backup)
            plan = dict(status='PREPARED_NO_WRITES', production_writes=False, plan_directory=str(repair),
                        before=module.OLD, after=module.NEW, rule_sha256=module.HISTORICAL_RULE_SHA,
                        before_sha256=module.sha(backup), evidence_sha256=module.sha(rehearsal.read_bytes()))
            (repair / 'plan.json').write_text(json.dumps(plan))
            receipt = dict(status='VERIFIED', plan_directory=str(repair), restore=False,
                           production_writes=True, changed_rows=1, query_ids=['query'],
                           other_weight_rows_and_fields_unchanged=True)
            for name in ('report.json', 'apply-attempt.json'):
                (repair / name).write_text(json.dumps(receipt))
            with patch.object(module, 'REPAIR', repair), patch.object(module, 'REHEARSAL', rehearsal):
                self.assertEqual(module.evidence()['repair_receipt_sha256'], module.sha((repair / 'report.json').read_bytes()))
                plan['rule_sha256'] = '0' * 64
                (repair / 'plan.json').write_text(json.dumps(plan))
                with self.assertRaisesRegex(ValueError, 'Repair plan'):
                    module.evidence()
                plan['rule_sha256'] = module.HISTORICAL_RULE_SHA
                (repair / 'plan.json').write_text(json.dumps(plan))
                receipt['changed_rows'] = 2
                (repair / 'report.json').write_text(json.dumps(receipt))
                with self.assertRaisesRegex(ValueError, 'receipt'):
                    module.evidence()


if __name__ == '__main__':
    unittest.main()
