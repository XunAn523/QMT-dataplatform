"""Tests for reviewed daily weight/current-finance updates."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import sync_hikyuu_daily_reference_updates as module
from sync_hikyuu_daily_reference_updates import (
    checked_file, finance_update_sql, validate_finance_report, validate_weight_report,
    weight_update_sql)


class DailyReferenceUpdateTests(unittest.TestCase):
    def test_scoped_preflight_does_not_call_the_other_source(self):
        old = [dict(market='SZ', code='000001', updated_date=20261026,
                    gudongrenshu=100, zongguben=1000)]
        finance = dict(report_directory='/finance', source_rows=1, target_rows=1,
                       source_file='/source', source_sha256='d',
                       missing_valid_candidate_file='/missing', missing_valid_candidate_sha256='e',
                       changed_valid_candidate_file='/changed', changed_valid_candidate_sha256='f',
                       desired_target_file='/desired', desired_target_sha256='g',
                       missing_invalid_date_rows=0, changed_invalid_date_rows=0,
                       held_identity_mismatch_rows=0)
        db = mock.Mock()
        db.rows.return_value = old
        def audit(output, label, *args):
            if label != 'current-finance':
                raise AssertionError('Finance scope attempted a weight source')
            return finance
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder, \
             mock.patch.object(module, 'ROOT', Path(folder)), \
             mock.patch.object(module, 'table_metadata', return_value={'stkfinance': {'uuid': 'f'}}), \
             mock.patch.object(module, 'run_metadata_audit', side_effect=audit), \
             mock.patch.object(module, 'validate_finance_report', return_value=(old, [], [], old, list(old[0]))), \
             mock.patch.object(module.review_ledger, 'load', side_effect=AssertionError('Finance scope read weight ledger')), \
             mock.patch.object(module, 'durable_json', side_effect=lambda path, value: path.write_text(json.dumps(value), encoding='utf-8')):
            report = module.preflight(db, isolate=True, scope='finance')
            plan = json.loads((Path(report['report_directory']) / 'plan.json').read_text())
            self.assertEqual((plan['schema_version'], plan['reference_scope']), (6, 'finance'))
            self.assertEqual(plan['weights'], {})
            self.assertFalse(report['production_writes'])

    def test_finance_only_publish_writes_and_verifies_without_weight_access(self):
        old = dict(market='SZ', code='000001', updated_date=20261026, gudongrenshu=100)
        new = dict(old, gudongrenshu=101)
        columns = list(old)
        ledger = module.review_ledger.empty()
        audit = dict(held_source_failures=0)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root = Path(folder).resolve()
            plan = dict(schema_version=6, reference_scope='finance', isolate_weights=True,
                        weight_review_ledger_sha256=module.review_ledger.digest(ledger),
                        weight_scope_policy_sha256=module.review_scopes.policy_hash(),
                        table_uuids={'stkfinance':'f'}, weights={}, finance=dict(
                            report_directory='/audit', target_rows_before=1,
                            target_sha256_before=hashlib.sha256(module.finance_jsonl([old])).hexdigest(),
                            backup_file='/backup', held_invalid=0, held_source_failures=0))
            db = mock.Mock()
            db.rows.side_effect = [[old], [new]]
            with mock.patch.object(module, 'load_plan', return_value=(plan, {'plan_sha256':'a'*64})), \
                 mock.patch.object(module, 'assert_repair_clear'), mock.patch.object(module, 'assert_no_unresolved_writes'), \
                 mock.patch.object(module.review_ledger, 'load', return_value=ledger), \
                 mock.patch.object(module, 'table_metadata', return_value={'stkfinance':{'uuid':'f'}}), \
                 mock.patch.object(module, 'load_audit_report', return_value=audit), \
                 mock.patch.object(module, 'validate_finance_report', return_value=([new], [], [new], [new], columns)), \
                 mock.patch.object(module, 'checked_file', return_value=[old]), \
                 mock.patch.object(module, 'compare_finance', return_value={'changed_valid_date_rows':1}), \
                 mock.patch.object(module, 'desired_target', return_value=[new]), \
                 mock.patch.object(module, 'validate_finance_change_scope', return_value={}), \
                 mock.patch.object(module, 'durable_json'):
                result = module.publish(db, root)
            self.assertEqual(result['finance_updated_rows'], 1)
            self.assertEqual(result['weight_rows_by_market'], {})
            self.assertTrue(result['production_writes'])
            self.assertIn('hku_base.stkfinance', db.request.call_args.args[0])
            self.assertEqual(db.rows.call_count, 2)

    def test_weight_only_preflight_does_not_call_finance_source(self):
        db = mock.Mock()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder, \
             mock.patch.object(module, 'ROOT', Path(folder)), mock.patch.object(module, 'MARKETS', ()), \
             mock.patch.object(module, 'table_metadata', return_value={'stkweight': {'uuid': 'w'}}), \
             mock.patch.object(module, 'run_metadata_audit', side_effect=AssertionError('Weight scope attempted finance')), \
             mock.patch.object(module.review_ledger, 'load', return_value=module.review_ledger.empty()), \
             mock.patch.object(module, 'durable_json', side_effect=lambda path, value: path.write_text(json.dumps(value), encoding='utf-8')):
            report = module.preflight(db, isolate=True, scope='weight')
            plan = json.loads((Path(report['report_directory']) / 'plan.json').read_text())
            self.assertEqual((plan['schema_version'], plan['reference_scope']), (6, 'weight'))
            self.assertIsNone(plan['finance'])
            self.assertFalse(report['production_writes'])

    def test_finance_batch_limit_separates_shareholders_from_other_fields(self):
        source, target = [], []
        for i in range(139):
            old = dict(market='SZ', code=f'{i:06d}', updated_date=20261026,
                       gudongrenshu=100, zongguben=1000)
            new = {**old, 'gudongrenshu': 101}
            if i < 8:
                new['zongguben'] = 1001
            target.append(old)
            source.append(new)
        summary = module.validate_finance_change_scope(source, target, source, list(source[0]))
        self.assertEqual(summary, {'shareholder_only': 131, 'other_fields': 8})

    def test_finance_batch_accepts_bulk_corrections_but_rejects_unexpected_keys(self):
        target = [dict(market='SZ', code=f'{i:06d}', updated_date=20261026,
                       gudongrenshu=100, zongguben=1000) for i in range(101)]
        source = [{**r, 'zongguben': 1001} for r in target]
        self.assertEqual(module.validate_finance_change_scope(source, target, source, list(source[0]))['other_fields'], 101)
        with self.assertRaisesRegex(ValueError, 'keys'):
            module.validate_finance_change_scope(source[:1], target, [], list(source[0]))

    def test_finance_batch_accepts_bulk_shareholder_updates(self):
        target = [dict(market='SZ', code=f'{i:06d}', updated_date=20261026,
                       gudongrenshu=100, zongguben=1000) for i in range(1001)]
        source = [{**r, 'gudongrenshu': 101} for r in target]
        self.assertEqual(module.validate_finance_change_scope(source, target, source, list(source[0]))['shareholder_only'], 1001)

    def test_finance_batch_rejects_source_or_target_duplicate_and_changed_tampering(self):
        old = dict(market='SZ', code='000001', updated_date=20261026,
                   gudongrenshu=100, zongguben=1000)
        new = {**old, 'gudongrenshu': 101}
        cols = list(old)
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            module.validate_finance_change_scope([new], [old, old], [new], cols)
        with self.assertRaisesRegex(ValueError, 'source values'):
            module.validate_finance_change_scope([new], [old], [{**new, 'gudongrenshu': 102}], cols)
        with self.assertRaisesRegex(ValueError, 'ambiguous'):
            module.validate_finance_change_scope([new], [old], [new], cols + ['gudongrenshu'])

    def test_reference_preflight_rechecks_and_records_139_changes(self):
        old = [dict(market='SZ', code=f'{i:06d}', updated_date=20261026,
                    gudongrenshu=100, zongguben=1000) for i in range(139)]
        new = [{**r, 'gudongrenshu': 101, 'zongguben': 1001 if i < 8 else 1000}
               for i, r in enumerate(old)]
        weight = dict(missing_target_rows=0, changed_value_rows=0,
                      changed_value_examples=[], report_directory='/weight',
                      source_rows=1, source_file='/source', source_sha256='a',
                      candidate_rows=0, candidate_file='/missing', candidate_sha256='b',
                      changed_candidate_rows=0, changed_candidate_file='/changed',
                      changed_candidate_sha256='c', target_fingerprint='x')
        finance = dict(report_directory='/finance', source_rows=139, target_rows=139,
                       source_file='/source', source_sha256='d',
                       missing_valid_candidate_file='/missing', missing_valid_candidate_sha256='e',
                       changed_valid_candidate_file='/changed', changed_valid_candidate_sha256='f',
                       desired_target_file='/desired', desired_target_sha256='g',
                       missing_invalid_date_rows=0, changed_invalid_date_rows=0,
                       held_identity_mismatch_rows=0)
        db = mock.Mock()
        db.rows.return_value = old
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder, \
             mock.patch.object(module, 'ROOT', Path(folder)), \
             mock.patch.object(module, 'table_metadata', return_value={'stkfinance': {'uuid': 'f'}}), \
             mock.patch.object(module, 'run_metadata_audit', side_effect=lambda output, label, *args:
                               finance if label == 'current-finance' else dict(weight, market=label[-2:].upper())), \
             mock.patch.object(module, 'validate_weight_report'), \
             mock.patch.object(module, 'validate_finance_report', return_value=(new, [], new, new, list(old[0]))), \
             mock.patch.object(module, 'durable_json', side_effect=lambda path, value: path.write_text(json.dumps(value), encoding='utf-8')), \
             mock.patch.object(module, 'weight_fingerprint', return_value='x'):
            report = module.preflight(db)
            self.assertEqual(report['finance_changed_valid_rows'], 139)
            self.assertEqual(report['finance_changed_categories'], {'shareholder_only': 131, 'other_fields': 8})
            self.assertFalse(report['production_writes'])
            plan = json.loads((Path(report['report_directory']) / 'plan.json').read_text())
            self.assertEqual(plan['finance']['changed_categories'], report['finance_changed_categories'])

    def test_finance_audit_accepts_pinned_139_candidates_for_live_classification(self):
        cols = ['market', 'code', 'updated_date', 'gudongrenshu'] + [f'value_{i}' for i in range(33)]
        rows = []
        for i in range(139):
            row = {name: 0 for name in cols}
            row.update(market='SZ', code=f'{i:06d}', updated_date=20261026, gudongrenshu=101)
            rows.append(row)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root = Path(folder).resolve()
            source_file, source_hash = self.write_rows(root, 'source.jsonl', rows)
            missing_file, missing_hash = self.write_rows(root, 'missing.jsonl', [])
            changed_file, changed_hash = self.write_rows(root, 'changed.jsonl', rows)
            desired_file, desired_hash = self.write_rows(root, 'desired.jsonl', rows)
            report = dict(status='LIVE_SOURCE_TARGET_GAP_REVIEW_REQUIRED', production_writes=False,
                          official_module_sha256=module.FINANCE_SHA256, tdx_host=module.FINANCE_TDX_HOST,
                          tdx_port=7709, held_identity_mismatch_rows=15, source_identity_mismatches=15,
                          changed_valid_date_rows=139, missing_valid_date_rows=0, valid_delta_rows=139,
                          source_rows=139, source_file=source_file, source_sha256=source_hash,
                          missing_valid_candidate_rows=0, missing_valid_candidate_file=missing_file,
                          missing_valid_candidate_sha256=missing_hash, changed_valid_candidate_rows=139,
                          changed_valid_candidate_file=changed_file, changed_valid_candidate_sha256=changed_hash,
                          desired_target_rows=139, desired_target_file=desired_file,
                          desired_target_sha256=desired_hash, columns=cols)
            with mock.patch.object(module, 'BASE', root):
                self.assertEqual(len(validate_finance_report(report)[2]), 139)
                report['held_identity_mismatch_rows'] = 14
                with self.assertRaisesRegex(ValueError, 'not eligible'):
                    validate_finance_report(report)

    def test_writer_lock_is_required_by_cli_entry_point(self):
        with mock.patch.object(module.os, 'name', 'nt'):
            with self.assertRaisesRegex(RuntimeError, 'Linux flock'):
                with module.writer_lock():
                    pass

    def write_rows(self, root, name, rows):
        path = root / name
        payload = ''.join(json.dumps(row, sort_keys=True) + '\n'
                          for row in rows).encode()
        path.write_bytes(payload)
        return str(path), hashlib.sha256(payload).hexdigest()

    def test_checked_file_pins_hash_and_count(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            path = Path(folder) / 'rows.jsonl'
            payload = b'{"value": 1}\n'
            path.write_bytes(payload)
            original = module.BASE
            try:
                module.BASE = Path(folder)
                self.assertEqual(checked_file(
                    path, hashlib.sha256(payload).hexdigest(), 1), [{'value': 1}])
                with self.assertRaisesRegex(ValueError, 'SHA256'):
                    checked_file(path, '0' * 64, 1)
            finally:
                module.BASE = original

    def test_isolated_plan_reload_allows_validated_partial_finance(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root=Path(folder).resolve()
            plan_dir=root/'plans'/'run_1'
            plan_dir.mkdir(parents=True)
            audit=dict(source_sha256='a', missing_valid_candidate_sha256='b',
                       changed_valid_candidate_sha256='c', desired_target_sha256='d',
                       source_rows=1, missing_valid_candidate_rows=0,
                       changed_valid_candidate_rows=0, desired_target_rows=1)
            finance=dict(report_directory='/audit', source_sha256='a', missing_sha256='b',
                         changed_sha256='c', desired_sha256='d', source_rows=1,
                         missing_rows=0, changed_rows=0, desired_rows=1)
            plan=dict(schema_version=5, isolate_weights=True,
                      status='HIKYUU_DAILY_REFERENCE_UPDATE_PREFLIGHT_VERIFIED_NO_WRITES',
                      report_directory=str(plan_dir), weights={}, finance=finance)
            raw=json.dumps(plan).encode()
            (plan_dir/'plan.json').write_bytes(raw)
            (plan_dir/'report.json').write_text(json.dumps(dict(plan_sha256=hashlib.sha256(raw).hexdigest())))
            with mock.patch.object(module, 'ROOT', root), mock.patch.object(module, 'MARKETS', ()), \
                 mock.patch.object(module, 'load_audit_report', return_value=audit), \
                 mock.patch.object(module, 'validate_finance_report') as validate:
                module.load_plan(plan_dir)
                validate.assert_called_once_with(audit, allow_partial=True)

    def test_scoped_plan_cannot_claim_another_scope_or_omit_finance(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root=Path(folder).resolve()
            plan_dir=root/'plans'/'run_1'
            plan_dir.mkdir(parents=True)
            def save(plan):
                raw=json.dumps(plan).encode()
                (plan_dir/'plan.json').write_bytes(raw)
                (plan_dir/'report.json').write_text(json.dumps(dict(plan_sha256=hashlib.sha256(raw).hexdigest())))
            base=dict(schema_version=6, isolate_weights=True,
                      status='HIKYUU_DAILY_REFERENCE_UPDATE_PREFLIGHT_VERIFIED_NO_WRITES',
                      report_directory=str(plan_dir), reference_scope='finance', weights={}, finance=None)
            with mock.patch.object(module, 'ROOT', root):
                save(base)
                with self.assertRaisesRegex(ValueError, 'scope differs'): module.load_plan(plan_dir)
                save(dict(base,reference_scope='weight',weights={},finance={}))
                with self.assertRaisesRegex(ValueError, 'scope differs'): module.load_plan(plan_dir)
                save(dict(base,schema_version=5))
                with self.assertRaisesRegex(ValueError, 'scope differs'): module.load_plan(plan_dir)

    def test_weight_report_pins_full_and_delta_files(self):
        fields = module.WEIGHT_FIELDS
        row = dict(zip(fields, ['BJ', '920196', 20261016] + [1.0] * 8))
        row['suogu'] = 0
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root = Path(folder).resolve()
            source_file, source_hash = self.write_rows(root, 'source.jsonl', [row])
            missing_file, missing_hash = self.write_rows(root, 'missing.jsonl', [row])
            changed_file, changed_hash = self.write_rows(root, 'changed.jsonl', [])
            report = dict(
                market='BJ', status='SOURCE_TARGET_GAP_REVIEW_REQUIRED',
                official_module_sha256=module.WEIGHT_SHA256,
                tdx_host=module.DEFAULT_TDX_HOST, tdx_port=7709,
                production_writes=False, extra_target_rows=0,
                source_rows=1, target_rows=0, missing_target_rows=1,
                changed_value_rows=0, source_file=source_file,
                source_sha256=source_hash, candidate_rows=1,
                candidate_file=missing_file, candidate_sha256=missing_hash,
                changed_candidate_rows=0, changed_candidate_file=changed_file,
                changed_candidate_sha256=changed_hash)
            report.update(weight_rule_sha256=module.rule_hash(), raw_source_file=source_file,
                          raw_source_sha256=source_hash)
            original = module.BASE
            try:
                module.BASE = root
                source, missing, changed = validate_weight_report(report)
                self.assertEqual((len(source), len(missing), len(changed)), (1, 1, 0))
                partial = dict(report, status='WEIGHT_PARTIAL_SOURCE_FAILURES_NO_WRITES',
                               target_rows=1, extra_target_rows=1,
                               exhausted_source_failures=[dict(requested_market=2,
                                   requested_code='920085', attempts=3,
                                   error_type='TimeoutError')])
                with self.assertRaisesRegex(ValueError, 'not eligible'):
                    validate_weight_report(partial)
                self.assertEqual(validate_weight_report(partial, isolate=True)[0], [row])
                partial['exhausted_source_failures'][0]['requested_code'] = '920196'
                with self.assertRaisesRegex(ValueError, 'conflicts with captured'):
                    validate_weight_report(partial, isolate=True)
                report['candidate_rows'] = 0
                with self.assertRaisesRegex(ValueError, 'not eligible'):
                    validate_weight_report(report)
            finally:
                module.BASE = original

    def test_finance_report_pins_official_endpoint_and_module(self):
        columns = ['market', 'code', 'updated_date'] + [f'value_{i}' for i in range(34)]
        row = {name: 0.0 for name in columns}
        row.update(market='BJ', code='920196', updated_date=20261016)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root = Path(folder).resolve()
            source_file, source_hash = self.write_rows(root, 'source.jsonl', [row])
            missing_file, missing_hash = self.write_rows(root, 'missing.jsonl', [])
            changed_file, changed_hash = self.write_rows(root, 'changed.jsonl', [])
            desired_file, desired_hash = self.write_rows(root, 'desired.jsonl', [row])
            report = dict(
                status='LIVE_SOURCE_TARGET_EXACT_COVERAGE_NO_WRITES',
                official_module_sha256=module.FINANCE_SHA256,
                tdx_host=module.FINANCE_TDX_HOST, tdx_port=7709,
                production_writes=False, held_identity_mismatch_rows=12,
                source_identity_mismatches=12,
                changed_valid_date_rows=0, missing_valid_date_rows=0,
                source_rows=1, source_file=source_file, source_sha256=source_hash,
                valid_delta_rows=0,
                missing_valid_candidate_rows=0,
                missing_valid_candidate_file=missing_file,
                missing_valid_candidate_sha256=missing_hash,
                changed_valid_candidate_rows=0,
                changed_valid_candidate_file=changed_file,
                changed_valid_candidate_sha256=changed_hash,
                desired_target_rows=1,
                desired_target_file=desired_file, desired_target_sha256=desired_hash,
                columns=columns)
            original = module.BASE
            try:
                module.BASE = root
                source, missing, changed, desired, names = validate_finance_report(report)
                self.assertEqual(
                    (len(source), len(missing), len(changed), len(desired), len(names)),
                    (1, 0, 0, 1, 37))
                partial = dict(report, status='LIVE_PARTIAL_SOURCE_FAILURES_NO_WRITES',
                               held_source_failures=1, source_failures=[dict(
                                   requested_market=0, requested_code='000001',
                                   error_type='TimeoutError', attempts=5)])
                with self.assertRaisesRegex(ValueError, 'not eligible'):
                    validate_finance_report(partial)
                self.assertEqual(validate_finance_report(partial, allow_partial=True)[0], [row])
                partial['source_failures'][0]['requested_market'] = 2
                partial['source_failures'][0]['requested_code'] = '920196'
                with self.assertRaisesRegex(ValueError, 'identities conflict'):
                    validate_finance_report(partial, allow_partial=True)
                empty_file, empty_hash = self.write_rows(root, 'empty-source.jsonl', [])
                partial.update(source_rows=0, source_file=empty_file, source_sha256=empty_hash,
                               source_failures=[dict(requested_market=0, requested_code='000001',
                                                     error_type='TimeoutError', attempts=5)])
                self.assertEqual(validate_finance_report(partial, allow_partial=True)[0], [])
                report['tdx_port'] = 7710
                with self.assertRaisesRegex(ValueError, 'not eligible'):
                    validate_finance_report(report)
            finally:
                module.BASE = original

    def test_changed_finance_row_is_pinned_and_update_is_fully_keyed(self):
        columns = ['market', 'code', 'updated_date', 'ipo_date'] + [
            f'value_{i}' for i in range(33)]
        row = {name: 1.0 for name in columns}
        row.update(market='SZ', code='301319', updated_date=20261016,
                   ipo_date=20220701)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root = Path(folder).resolve()
            source_file, source_hash = self.write_rows(root, 'source.jsonl', [row])
            missing_file, missing_hash = self.write_rows(root, 'missing.jsonl', [])
            changed_file, changed_hash = self.write_rows(root, 'changed.jsonl', [row])
            desired_file, desired_hash = self.write_rows(root, 'desired.jsonl', [row])
            report = dict(
                status='LIVE_SOURCE_TARGET_GAP_REVIEW_REQUIRED',
                official_module_sha256=module.FINANCE_SHA256,
                tdx_host=module.FINANCE_TDX_HOST, tdx_port=7709,
                production_writes=False, held_identity_mismatch_rows=0,
                source_identity_mismatches=0, changed_valid_date_rows=1,
                missing_valid_date_rows=0, valid_delta_rows=1,
                source_rows=1, source_file=source_file, source_sha256=source_hash,
                missing_valid_candidate_rows=0,
                missing_valid_candidate_file=missing_file,
                missing_valid_candidate_sha256=missing_hash,
                changed_valid_candidate_rows=1,
                changed_valid_candidate_file=changed_file,
                changed_valid_candidate_sha256=changed_hash,
                desired_target_rows=1, desired_target_file=desired_file,
                desired_target_sha256=desired_hash, columns=columns)
            original = module.BASE
            try:
                module.BASE = root
                _, missing, changed, _, names = validate_finance_report(report)
                self.assertEqual((len(missing), len(changed)), (0, 1))
                sql = finance_update_sql(changed[0], names)
                self.assertIn(
                    "WHERE market='SZ' AND code='301319' AND updated_date=20261016",
                    sql)
                self.assertIn('ipo_date=20220701', sql)
                self.assertIn('SETTINGS mutations_sync=2', sql)
            finally:
                module.BASE = original

    def test_weight_update_is_keyed_and_numeric(self):
        fields = ('market', 'code', 'date', 'countAsGift', 'countForSell',
                  'priceForSell', 'bonus', 'countOfIncreasement', 'totalCount',
                  'freeCount', 'suogu')
        row = dict(zip(fields, ['SZ', '301319', 20260702] + [1.5] * 8))
        row['suogu'] = 0
        sql = weight_update_sql(row)
        self.assertIn("WHERE market='SZ' AND code='301319' AND date=20260702", sql)
        self.assertIn('SETTINGS mutations_sync=2', sql)
        row['code'] = "1' OR 1"
        with self.assertRaisesRegex(ValueError, 'Unsafe'):
            weight_update_sql(row)


if __name__ == '__main__':
    unittest.main()
