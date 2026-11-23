from contextlib import nullcontext
from contextlib import ExitStack
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
import run_hikyuu_reference_daily as runner
from sync_hikyuu_daily_reference_updates import isolated_weights
from test_classify_weight_changes import row
from classify_weight_changes import keyed
import sync_hikyuu_daily_reference_updates as reference


class ReferenceOnlyTests(unittest.TestCase):
    def setUp(self):
        patcher = patch.object(runner.review_ledger, 'load', return_value=runner.review_ledger.empty())
        patcher.start()
        self.addCleanup(patcher.stop)
    def test_pinned_trial_does_not_recapture_or_discover(self):
        with patch.object(runner, 'assert_repair_clear'), \
             patch.object(runner, 'writer_lock', return_value=nullcontext()), \
             patch.object(runner, 'market_snapshot', return_value={'parts': 'same'}), \
             patch.object(runner, 'durable_json'), \
             patch.object(runner, 'publish', return_value={'production_writes': True}) as publish, \
             patch.object(runner, 'preflight') as preflight, \
             patch.object(runner, 'sync_directory') as directory:
            result = runner.trial(Mock(), Path('/pinned'), Path('/output'))
            publish.assert_called_once()
            self.assertEqual(publish.call_args.args[1], Path('/pinned'))
            preflight.assert_not_called()
            directory.assert_not_called()
            self.assertTrue(result['market_parts_unchanged'])

    def test_trial_market_change_is_not_reported_as_success(self):
        with patch.object(runner, 'assert_repair_clear'), \
             patch.object(runner, 'writer_lock', return_value=nullcontext()), \
             patch.object(runner, 'market_snapshot', side_effect=[{'parts': 'before'}, {'parts': 'after'}]), \
             patch.object(runner, 'durable_json') as save, \
             patch.object(runner, 'publish', return_value={'production_writes': True}):
            with self.assertRaisesRegex(ValueError, 'do not rerun'):
                runner.trial(Mock(), Path('/pinned'), Path('/output'))
            self.assertIn(Path('/output/reference-published.json'), [c.args[0] for c in save.call_args_list])

    def test_write_boundary_rejects_market_and_deletion_statements(self):
        db = Mock()
        guarded = runner.ReferenceDB(db)
        for sql in ['INSERT INTO hku_data.day_k FORMAT JSONEachRow\n{}',
                    'ALTER TABLE hku_data.min_k UPDATE close=0 WHERE 1',
                    'ALTER TABLE hku_base.stkweight DELETE WHERE 1',
                    'TRUNCATE TABLE hku_base.stock',
                    'INSERT INTO hku_base.stock SELECT * FROM hku_data.day_k']:
            with self.assertRaises(ValueError):
                guarded.request(sql, write=True)
        db.request.assert_not_called()
        guarded.request('INSERT INTO hku_base.stock (code) FORMAT JSONEachRow\n{"code":"000001"}', write=True)
        self.assertTrue(guarded.write_attempted)

    def test_execute_calls_only_reference_stages(self):
        with patch.object(runner, 'assert_repair_clear'), patch.object(runner, 'assert_no_unresolved_writes'), \
             patch.object(runner, 'writer_lock', return_value=nullcontext()), \
             patch.object(runner, 'sync_directory', return_value={}) as directory, \
             patch.object(runner, 'durable_json'), \
             patch.object(runner, 'preflight', return_value={'report_directory': '/plan'}) as prepare, \
             patch.object(runner, 'publish', return_value={}) as publish:
            result = runner.run(Mock(), execute=True)
            directory.assert_called_once()
            self.assertTrue(directory.call_args.kwargs['execute'])
            self.assertTrue(prepare.call_args.kwargs['isolate'])
            publish.assert_called_once()
            self.assertEqual(result['kline_write_stages'], 0)

    def test_opted_in_bar_connector_reaches_directory_only(self):
        connector = Mock()
        with patch.object(runner, 'assert_repair_clear'), patch.object(runner, 'assert_no_unresolved_writes'), \
             patch.object(runner, 'writer_lock', return_value=nullcontext()), \
             patch.object(runner, 'sync_directory', return_value={}) as directory, \
             patch.object(runner, 'durable_json'), \
             patch.object(runner, 'preflight', return_value={'report_directory': '/plan'}) as prepare, \
             patch.object(runner, 'publish', return_value={}):
            runner.run(Mock(), execute=True, directory_coverage_connector=connector)
            self.assertIs(directory.call_args.kwargs['coverage_connector'], connector)
            self.assertNotIn('coverage_connector', prepare.call_args.kwargs)

    def test_directory_recovery_does_not_run_other_reference_stages(self):
        connector=Mock()
        with patch.object(runner, 'assert_repair_clear'), \
             patch.object(runner, 'recover_pending', return_value={
                 'status': 'DIRECTORY_RETRY_VERIFIED', 'production_writes': True}) as recover, \
             patch.object(runner, 'preflight') as prepare, \
             patch.object(runner, 'publish') as publish:
            result=runner.recover_directory(Mock(), coverage_connector=connector)
            self.assertEqual(result['status'], 'DIRECTORY_RETRY_VERIFIED')
            self.assertEqual(result['kline_write_stages'], 0)
            self.assertIs(recover.call_args.kwargs['coverage_connector'], connector)
            prepare.assert_not_called()
            publish.assert_not_called()

    def test_pending_reference_audit_recovers_without_directory_replay(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            control=Path(directory)
            path=control/'reference-updates'/'retry-state.json'
            path.parent.mkdir()
            path.write_text(json.dumps(dict(status='REFERENCE_UPDATES_RETRY_PENDING',
                                            production_writes=False, report_directory='/audit')), encoding='utf-8')
            def save(target, value):
                target.write_text(json.dumps(value), encoding='utf-8')
            with patch.object(runner, 'CONTROL', control), \
                 patch.object(runner, 'assert_repair_clear'), \
                 patch.object(runner, 'assert_no_unresolved_writes'), \
                 patch.object(runner, 'writer_lock', return_value=nullcontext()), \
                 patch.object(runner, 'durable_json', side_effect=save), \
                 patch.object(runner, 'sync_directory') as stock, \
                 patch.object(runner, 'preflight', return_value={'report_directory':'/plan'}), \
                 patch.object(runner, 'publish', return_value=dict(
                     status='HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED',
                     production_writes=True)) as publish:
                result=runner.recover_reference_updates(Mock())
                self.assertTrue(result['production_writes'])
                self.assertEqual(result['kline_write_stages'], 0)
                publish.assert_called_once()
                stock.assert_not_called()
                self.assertEqual(runner.recover_reference_updates(Mock())['status'],
                                 'REFERENCE_RETRY_NOT_REQUIRED')
                publish.assert_called_once()

    def test_reference_recovery_rejects_unknown_prior_write(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            control=Path(directory)
            path=control/'reference-updates'/'retry-state.json'
            path.parent.mkdir()
            path.write_text(json.dumps(dict(status='REFERENCE_UPDATES_RETRY_PENDING',
                                            production_writes=None)), encoding='utf-8')
            with patch.object(runner, 'CONTROL', control), patch.object(runner, 'preflight') as prepare:
                with self.assertRaisesRegex(ValueError, 'requires reconciliation'):
                    runner.recover_reference_updates(Mock())
                prepare.assert_not_called()

    def test_reference_recovery_reports_partial_as_pending(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            control=Path(directory)
            path=control/'reference-updates'/'retry-state.json'
            path.parent.mkdir()
            path.write_text(json.dumps(dict(status='REFERENCE_UPDATES_RETRY_PENDING',
                                            production_writes=False, report_directory='/audit')), encoding='utf-8')
            with patch.object(runner, 'CONTROL', control), \
                 patch.object(runner, 'assert_repair_clear'), \
                 patch.object(runner, 'writer_lock', return_value=nullcontext()), \
                 patch.object(runner, 'run_reference_stage', return_value=dict(
                     status='HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED',
                     production_writes=True, retry_exhausted=True)):
                result=runner.recover_reference_updates(Mock())
                self.assertEqual(result['status'], 'REFERENCE_ONLY_UPDATES_RETRY_PENDING')
                self.assertTrue(result['production_writes'])

    def test_directory_source_failure_does_not_block_reference_updates(self):
        from hikyuu_daily_recovery import DailyStageError
        failure = DailyStageError(dict(error='TDX unavailable', error_type='ConnectionError',
                                       failed_stage='stock_directory', production_writes=False,
                                       do_not_rerun=False))
        with patch.object(runner, 'assert_repair_clear'), patch.object(runner, 'assert_no_unresolved_writes'), \
             patch.object(runner, 'writer_lock', return_value=nullcontext()), \
             patch.object(runner, 'sync_directory', side_effect=failure) as directory, \
             patch.object(runner, 'durable_json') as save, \
             patch('reference_stage_retry.time.sleep'), \
             patch.object(runner, 'preflight', return_value={'report_directory': '/plan'}), \
             patch.object(runner, 'publish', return_value={}) as publish:
            # The retry helper binds sleep as its default; avoid real waits.
            from reference_stage_retry import run_directory_stage
            with patch.object(runner, 'run_directory_stage', side_effect=lambda op, check, record:
                              run_directory_stage(op, check, record, sleep=lambda _: None)):
                result = runner.run(Mock(), execute=True)
            self.assertEqual(directory.call_count, 3)
            self.assertEqual(save.call_count, 4)
            publish.assert_called_once()
            self.assertEqual(result['status'], 'REFERENCE_ONLY_DIRECTORY_RETRY_PENDING')

    def test_directory_ambiguous_write_stops_other_reference_stages(self):
        from hikyuu_daily_recovery import DailyStageError
        failure = DailyStageError(dict(error='unknown outcome', error_type='ConnectionError',
                                       failed_stage='stock_directory', production_writes=None,
                                       do_not_rerun=True))
        with patch.object(runner, 'assert_repair_clear'), patch.object(runner, 'assert_no_unresolved_writes'), \
             patch.object(runner, 'sync_directory', side_effect=failure), \
             patch.object(runner, 'preflight') as prepare:
            with self.assertRaises(DailyStageError):
                runner.run(Mock(), execute=True)
            prepare.assert_not_called()

    def test_directory_identity_review_does_not_block_reference_updates(self):
        from hikyuu_daily_recovery import DailyStageError
        failure=DailyStageError(dict(error='identity conflict', error_type='ValueError',
                                     failed_stage='stock_directory', production_writes=False,
                                     do_not_rerun=False))
        with patch.object(runner, 'assert_repair_clear'), patch.object(runner, 'assert_no_unresolved_writes'), \
             patch.object(runner, 'writer_lock', return_value=nullcontext()), \
             patch.object(runner, 'sync_directory', side_effect=failure), \
             patch.object(runner, 'durable_json'), \
             patch.object(runner, 'preflight', return_value={'report_directory':'/plan'}), \
             patch.object(runner, 'publish', return_value={}) as publish:
            result=runner.run(Mock(), execute=True)
            self.assertEqual(result['status'], 'REFERENCE_ONLY_DIRECTORY_REVIEW_REQUIRED')
            publish.assert_called_once()

    def test_reference_source_failure_is_pending_after_directory_success(self):
        from prepare_hikyuu_daily_incremental import MetadataAuditError
        failure=MetadataAuditError('finance', '/audit', dict(
            error='offline', error_type='ConnectionError', production_writes=False))
        from reference_stage_retry import run_reference_stage
        with patch.object(runner, 'assert_repair_clear'), patch.object(runner, 'assert_no_unresolved_writes'), \
             patch.object(runner, 'writer_lock', return_value=nullcontext()), \
             patch.object(runner, 'sync_directory', return_value={'status': 'STOCK_DISCOVERY_VERIFIED'}), \
             patch.object(runner, 'durable_json'), \
             patch.object(runner, 'preflight', side_effect=failure) as prepare, \
             patch.object(runner, 'publish') as publish, \
             patch.object(runner, 'run_reference_stage', side_effect=lambda p, w, e, c, r:
                          run_reference_stage(p, w, e, c, r, sleep=lambda _: None)):
            result=runner.run(Mock(), execute=True)
            self.assertEqual(result['status'], 'REFERENCE_ONLY_UPDATES_RETRY_PENDING')
            self.assertEqual(prepare.call_count, 3)
            publish.assert_not_called()

    def test_scoped_reference_source_failure_does_not_stop_other_scope(self):
        def prepare(db, isolate, scope):
            if scope == 'weight':
                raise ValueError('weight source requires recheck')
            return {'report_directory':'/finance'}
        with patch.object(runner, 'assert_repair_clear'), patch.object(runner, 'assert_no_unresolved_writes'), \
             patch.object(runner, 'writer_lock', return_value=nullcontext()), \
             patch.object(runner, 'sync_directory', return_value={'status':'STOCK_DISCOVERY_VERIFIED'}), \
             patch.object(runner.review_ledger, 'load', side_effect=AssertionError('unrelated weight ledger')), \
             patch.object(runner, 'durable_json') as save, patch.object(runner, 'preflight', side_effect=prepare), \
             patch.object(runner, 'publish', return_value=dict(status='HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED',
                                                               production_writes=True, finance_inserted_rows=1)) as publish:
            result = runner.run(Mock(), execute=True, scoped_reference=True)
            self.assertEqual(result['status'], 'REFERENCE_ONLY_UPDATES_RETRY_PENDING')
            self.assertEqual(result['reference_updates']['finance_inserted_rows'], 1)
            self.assertEqual(result['reference_updates']['scopes']['weight']['status'], 'REFERENCE_SCOPE_REVIEW_PENDING')
            publish.assert_called_once()
            self.assertTrue(any(str(call.args[0]).endswith('retry-state-weight.json') for call in save.call_args_list))

    def test_scoped_recovery_does_not_replay_completed_or_unknown_writes(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder, patch.object(runner, 'CONTROL', Path(folder)):
            path = Path(folder)/'reference-updates'/'retry-state-finance.json'
            path.parent.mkdir()
            path.write_text(json.dumps(dict(status='REFERENCE_UPDATES_RETRY_PENDING',
                                             reference_scope='finance', production_writes=False)))
            verified = dict(status='HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED',
                            production_writes=True, finance_inserted_rows=1)
            with patch.object(runner, 'assert_repair_clear'), patch.object(runner, 'assert_no_unresolved_writes'), \
                 patch.object(runner, 'durable_json', side_effect=lambda target, value: target.write_text(json.dumps(value))), \
                 patch.object(runner, 'writer_lock', return_value=nullcontext()), \
                 patch.object(runner, 'preflight', return_value={'report_directory':'/finance'}), \
                 patch.object(runner, 'publish', return_value=verified) as publish:
                result = runner.recover_scoped_reference_updates(Mock(), 'finance')
                self.assertEqual(result['finance_inserted_rows'], 1)
                self.assertEqual(runner.recover_scoped_reference_updates(Mock(), 'finance')['status'],
                                 'REFERENCE_RETRY_NOT_REQUIRED')
                publish.assert_called_once()
                path.write_text(json.dumps(dict(status='REFERENCE_UPDATES_RETRY_PENDING',
                                                 reference_scope='finance', production_writes=None)))
                with self.assertRaisesRegex(ValueError, 'reconciliation'):
                    runner.recover_scoped_reference_updates(Mock(), 'finance')
                publish.assert_called_once()

    def test_partial_reference_notification_reports_pending_counts(self):
        from hikyuu_daily_wecom import message_for
        message=message_for(dict(status='REFERENCE_ONLY_UPDATES_RETRY_PENDING',
                                 reference_updates=dict(finance_held_source_failures=2,
                                                        weight_held_source_failures=3)))
        self.assertIn('部分来源等待补偿', message)
        self.assertIn('财务来源待补偿：2', message)
        self.assertIn('权息来源待补偿：3', message)
        self.assertNotIn('需要人工复核', message)
        message=message_for(dict(status='REFERENCE_ONLY_UPDATES_RETRY_PENDING',
                                 reference_updates=dict(scopes={'weight':dict(status='REFERENCE_SCOPE_REVIEW_PENDING')})))
        self.assertIn('权息来源待补偿：阶段待核对，数量未知', message)

    def test_preflight_cannot_publish(self):
        with patch.object(runner, 'assert_repair_clear'), patch.object(runner, 'assert_no_unresolved_writes'), \
             patch.object(runner, 'writer_lock', return_value=nullcontext()), \
             patch.object(runner, 'sync_directory', return_value={}) as directory, \
             patch.object(runner, 'preflight', return_value={}), patch.object(runner, 'publish') as publish:
            runner.run(Mock())
            self.assertFalse(directory.call_args.kwargs['execute'])
            publish.assert_not_called()

    def test_isolation_preserves_old_event_and_updates_other_symbol(self):
        target = keyed([row(), row('600000')], 'SH')
        new = row(date=20260930)
        updated = row('600000', totalCount=110)
        desired, missing, changed, classification = isolated_weights([new, updated], [new], [updated], target)
        self.assertEqual(missing, [])
        self.assertEqual(changed, [updated])
        self.assertEqual(desired[('SH', '688316', 20261015)], row())
        self.assertNotIn(('SH', '688316', 20260930), desired)
        self.assertEqual(classification['held_symbols'], [['SH', '688316']])

    def test_source_disappearance_preserves_rows_without_global_failure(self):
        target = keyed([row(code=f'{i:06d}') for i in range(11)], 'SH')
        desired, missing, changed, summary = isolated_weights([], [], [], target, latest=True)
        self.assertEqual(desired, target)
        self.assertEqual(len(summary['held_symbols']), 11)

    def test_network_unavailable_weight_symbol_is_preserved_without_false_review(self):
        old = row('600000')
        untouched = row('600001')
        updated = row('600001', totalCount=110)
        actual = keyed([old, untouched], 'SH')
        desired, missing, changed, summary = isolated_weights(
            [updated], [], [updated], actual, latest=True,
            source_unavailable={('SH', '600000')})
        self.assertEqual(desired[('SH', '600000', old['date'])], old)
        self.assertEqual(changed, [updated])
        self.assertNotIn(['SH', '600000'], summary['held_symbols'])

    def test_partial_weight_publication_preserves_failed_symbol_and_updates_other(self):
        old, other = row('600000'), row('600001')
        updated = row('600001', totalCount=110)
        actual = keyed([old, other], 'SH')
        unavailable = {('SH', '600000')}
        _, _, _, classification = isolated_weights([updated], [], [updated], actual,
                                                    scoped=True, latest=True,
                                                    source_unavailable=unavailable)
        weight = dict(report_directory='/audit', target_fingerprint='same',
                      classification=classification, unavailable=[['SH', '600000']],
                      backup_file='/backup', backup_sha256='hash', backup_rows=2)
        finance = dict(report_directory='/finance', target_rows_before=0,
                       backup_file='/finance-backup', target_sha256_before=hashlib.sha256(b'').hexdigest(),
                       held_invalid=0)
        plan = dict(isolate_weights=True, schema_version=5,
                    weight_scope_policy_sha256=reference.review_scopes.policy_hash(),
                    weight_review_ledger_sha256=runner.review_ledger.digest(runner.review_ledger.empty()),
                    weights={'SH':weight}, finance=finance,
                    table_uuids={'stkweight':'w', 'stkfinance':'f'})
        failure = dict(requested_market=1, requested_code='600000', attempts=3,
                       error_type='TimeoutError')
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            replacements = dict(MARKETS=('SH',), assert_repair_clear=Mock(), assert_no_unresolved_writes=Mock(),
                load_plan=Mock(return_value=(plan, {'plan_sha256':'p'})),
                table_metadata=Mock(return_value={'stkweight':{'uuid':'w'}, 'stkfinance':{'uuid':'f'}}),
                load_audit_report=Mock(return_value={'market':'SH', 'exhausted_source_failures':[failure]}),
                validate_weight_report=Mock(return_value=([updated], [], [updated])),
                weight_fingerprint=Mock(return_value='same'),
                weight_target_rows=Mock(side_effect=lambda *a: copy.deepcopy(actual)),
                checked_file=Mock(side_effect=lambda path, *a: [] if path == '/finance-backup' else [old, other]),
                validate_finance_report=Mock(return_value=([], [], [], [], ['market','code','updated_date'])),
                validate_finance_change_scope=Mock(return_value={}),
                weight_update_sql=Mock(return_value='ALTER TABLE hku_base.stkweight UPDATE x=1'),
                durable_json=Mock(side_effect=lambda p, v: p.write_text(json.dumps(v))))
            for name, value in replacements.items():
                stack.enter_context(patch.object(reference, name, value))
            db=Mock()
            db.rows.return_value=[]
            db.request.side_effect=lambda *a, **kw: actual.update(keyed([updated], 'SH'))
            result=reference.publish(db, Path(tmp))
            self.assertEqual(result['weight_held_source_failures'], 1)
            self.assertEqual(actual[('SH','600000',old['date'])],old)
            self.assertEqual(actual[('SH','600001',other['date'])],updated)
            db.request.assert_called_once()

    def test_weight_only_publish_never_queries_or_writes_finance(self):
        actual = keyed([row('600000')], 'SH')
        updated = row('600000', totalCount=110)
        _, _, _, classification = isolated_weights([updated], [], [updated], actual,
                                                     scoped=True, latest=True)
        ledger = runner.review_ledger.empty()
        plan = dict(isolate_weights=True, schema_version=6, reference_scope='weight',
                    weight_scope_policy_sha256=reference.review_scopes.policy_hash(),
                    weight_review_ledger_sha256=runner.review_ledger.digest(ledger),
                    weights={'SH':dict(report_directory='/audit', target_fingerprint='same',
                                       classification=classification, backup_file='/backup',
                                       backup_sha256='hash', backup_rows=1)}, finance=None,
                    table_uuids={'stkweight':'w'})
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            replacements = dict(MARKETS=('SH',), assert_repair_clear=Mock(), assert_no_unresolved_writes=Mock(),
                load_plan=Mock(return_value=(plan, {'plan_sha256':'p'})),
                table_metadata=Mock(return_value={'stkweight':{'uuid':'w'}}),
                load_audit_report=Mock(return_value={'market':'SH'}),
                validate_weight_report=Mock(return_value=([updated], [], [updated])),
                weight_fingerprint=Mock(return_value='same'),
                weight_target_rows=Mock(side_effect=lambda *a: copy.deepcopy(actual)),
                checked_file=Mock(return_value=[row('600000')]),
                durable_json=Mock(side_effect=lambda p, v: p.write_text(json.dumps(v))))
            for name, value in replacements.items(): stack.enter_context(patch.object(reference,name,value))
            stack.enter_context(patch.object(runner.review_ledger,'load',return_value=ledger))
            confirmation = stack.enter_context(patch('reference_send_recovery.confirm', return_value=True))
            db=Mock()
            def response_lost(*args, **kwargs):
                actual.update(keyed([updated], 'SH'))
                raise TimeoutError('response lost')
            db.request.side_effect=response_lost
            result=reference.publish(db, Path(tmp))
            self.assertEqual(result['weight_updated_rows'], 1)
            self.assertEqual(result['finance_rows'], 0)
            self.assertEqual(len(result['recovered_queries']), 1)
            confirmation.assert_called_once()
            db.rows.assert_not_called()
            self.assertIn('hku_base.stkweight', db.request.call_args.args[0])

    def test_publish_holds_date_move_but_allows_same_symbol_new_data_without_projection(self):
        actual = keyed([row()], 'SH')
        source = [row('600000'), row(date=20260930), row(date=20261102, bonus=1050, totalCount=900, freeCount=800)]
        _, _, _, classification = isolated_weights(source, source, [], actual, {}, scoped=True, latest=True)
        weight = dict(report_directory='/audit', target_fingerprint='same', classification=classification,
                      backup_file='/backup', backup_sha256='hash', backup_rows=1)
        finance = dict(report_directory='/finance', target_rows_before=0, backup_file='/finance-backup',
                       target_sha256_before=hashlib.sha256(b'').hexdigest(), held_invalid=0)
        plan = dict(isolate_weights=True, schema_version=5,
                    weight_scope_policy_sha256=reference.review_scopes.policy_hash(),
                    weight_review_ledger_sha256=runner.review_ledger.digest(runner.review_ledger.empty()),
                    weights={'SH': weight}, finance=finance,
                    table_uuids={'stkweight': 'w', 'stkfinance': 'f'})
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            def insert(db, table, fields, rows, query):
                self.assertEqual(table, 'stkweight')
                self.assertEqual(rows, [row('600000')])
                actual.update(keyed(rows, 'SH'))
            replacements = dict(MARKETS=('SH',), assert_repair_clear=Mock(), assert_no_unresolved_writes=Mock(),
                load_plan=Mock(return_value=(plan, {'plan_sha256': 'p'})),
                table_metadata=Mock(return_value={'stkweight': {'uuid': 'w'}, 'stkfinance': {'uuid': 'f'}}),
                load_audit_report=Mock(return_value={'market':'SH'}),
                validate_weight_report=Mock(return_value=(source, source, [])),
                weight_fingerprint=Mock(return_value='same'),
                weight_target_rows=Mock(side_effect=lambda *a: copy.deepcopy(actual)),
                checked_file=Mock(side_effect=lambda path, *a: [] if path == '/finance-backup' else [row()]),
                validate_finance_report=Mock(return_value=([], [], [], [], ['market','code','updated_date'])),
                validate_finance_change_scope=Mock(return_value={}),
                insert_json=Mock(side_effect=insert),
                durable_json=Mock(side_effect=lambda p, v: p.write_text(json.dumps(v))))
            for name, value in replacements.items():
                stack.enter_context(patch.object(reference, name, value))
            db = Mock()
            db.rows.return_value = []
            result = reference.publish(db, Path(tmp))
            self.assertEqual(result['weight_inserted_rows'], 1)
            self.assertEqual(result['weight_held_symbols'], [['SH', '688316']])
            db.request.assert_not_called()
            self.assertIn(('SH', '688316', 20261015), actual)
            self.assertNotIn(('SH', '688316', 20260930), actual)



if __name__ == '__main__':
    unittest.main()
