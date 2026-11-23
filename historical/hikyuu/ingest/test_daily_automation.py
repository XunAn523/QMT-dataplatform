from contextlib import ExitStack
from datetime import datetime
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch, MagicMock

from historical.hikyuu.ingest.daily_automation import summarize, notify_once, calendar_status, receipt_activity, ZONE
from historical.hikyuu.ingest.daily_ack_snapshot import compact
from historical.hikyuu.ingest.daily_market_calendar import capture_calendar
from historical.hikyuu.ingest.run_daily_automatic_server import retire_previous_receivers


class AutomationTests(unittest.TestCase):
    def test_notification_leads_with_short_period_ingestion_count(self):
        from historical.hikyuu.ingest.market_daily_schedule import PERIODS
        symbols=[f'{n:06d}.SZ' for n in range(1,27)]
        plan=dict(holdings=symbols,securities=[dict(symbol=code) for code in symbols])
        entries={}
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            for n,code in enumerate(symbols):
                digest=f'{n:064x}'
                periods=[dict(table=table,status='VERIFIED',source_rows=1,inserted_this_run=1,
                              mutations_this_run=0,production_writes=True) for table,_ in PERIODS[:7]]
                if n==25:
                    periods=[dict(table=table,status='SOURCE_REVIEW_REQUIRED') for table,_ in PERIODS[:7]]
                full=dict(schema='terminal-daily-symbol-result-v1',status='SYMBOL_PARTIAL_REQUIRES_REVIEW',
                          code=code,trade_day='2026-11-12',plan_sha256='a'*64,bundle_sha256=digest,
                          production_writes=True,cache_cleanup_authorized=False,periods=periods)
                (root/(digest+'.json')).write_text(json.dumps(full),encoding='utf-8')
                entries[digest]=compact(full)
            stats=receipt_activity(plan,entries,'holdings',root)
            self.assertEqual(stats['symbols_with_short_complete'],25)
            summary=dict(phase='holdings',trade_day='2026-11-12',total=26,verified=0,review=1,missing=0,
                         review_symbols=[symbols[-1]],receipt_activity=stats)
            sender=MagicMock(); notify_once(root,summary,'secret',sender)
            message=sender.call_args.args[1]
            self.assertIn('\n已入库：25/26 只\n',message)
            self.assertIn('当日七个短周期均经SQL核验',message)
            (root/(f'{0:064x}'+'.json')).unlink()
            stats=receipt_activity(plan,entries,'holdings',root)
            self.assertEqual((stats['symbols_with_short_complete'],stats['unavailable_receipts']),(24,1))
            summary['receipt_activity']=stats
            with tempfile.TemporaryDirectory() as second:
                notify_once(second,summary,'secret',sender)
            self.assertIn('已入库：至少 24/26 只',sender.call_args.args[1])

    def test_conflicting_receipts_do_not_claim_short_period_complete(self):
        from historical.hikyuu.ingest.market_daily_schedule import PERIODS
        code='600519.SH'; plan=dict(holdings=[code],securities=[dict(symbol=code)])
        entries={}
        with tempfile.TemporaryDirectory() as tmp:
            for n in (1,2):
                digest=str(n)*64
                periods=[dict(table=table,status='VERIFIED',source_rows=1,inserted_this_run=0,
                              mutations_this_run=0,production_writes=False) for table,_ in PERIODS[:7]]
                if n==2: periods[0]=dict(table='min_k',status='REVIEW_REQUIRED',production_writes='UNKNOWN')
                full=dict(schema='terminal-daily-symbol-result-v1',status='SYMBOL_PARTIAL_REQUIRES_REVIEW',
                          code=code,trade_day='2026-11-12',plan_sha256='a'*64,bundle_sha256=digest,
                          production_writes='UNKNOWN',cache_cleanup_authorized=False,periods=periods)
                (Path(tmp)/(digest+'.json')).write_text(json.dumps(full),encoding='utf-8')
                entries[digest]=compact(full)
            self.assertEqual(receipt_activity(plan,entries,'holdings',tmp)['symbols_with_short_complete'],0)

    def test_receipts_report_partial_confirmed_writes_and_unknown_outcomes(self):
        plan=dict(holdings=['600519.SH'],securities=[dict(symbol='600519.SH')])
        digest='a'*64
        full=dict(schema='terminal-daily-symbol-result-v1',status='SYMBOL_PARTIAL_REQUIRES_REVIEW',
                  code='600519.SH',trade_day='2026-11-12',plan_sha256='b'*64,bundle_sha256=digest,
                  production_writes='UNKNOWN',cache_cleanup_authorized=False,
                  periods=[dict(table='min_k',status='VERIFIED',source_rows=241,inserted_this_run=240,
                                mutations_this_run=0,production_writes=True),
                           dict(table='day_k',status='VERIFIED',source_rows=1,inserted_this_run=0,
                                mutations_this_run=0,production_writes=False),
                           dict(table='month_k',status='REVIEW_REQUIRED',production_writes='UNKNOWN')])
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp)/(digest+'.json')).write_text(json.dumps(full),encoding='utf-8')
            entries={digest:compact(full)}
            stats=receipt_activity(plan,entries,'holdings',tmp)
            self.assertEqual((stats['symbols_with_verified'],stats['symbols_with_writes'],stats['inserted_rows'],
                              stats['unknown_periods'],stats['unavailable_receipts']),(1,1,240,1,0))
            self.assertEqual((stats['symbols_with_day'],stats['symbols_with_short_complete']),(1,0))
            self.assertEqual(stats['per_symbol']['600519.SH'],dict(verified=2,suspended=0,inserted_rows=240,review=['month_k']))
            summary=dict(phase='holdings',trade_day='2026-11-12',total=1,verified=0,review=1,missing=0,
                         review_symbols=['600519.SH'],receipt_activity=stats)
            sender=MagicMock()
            notify_once(tmp,summary,'secret',sender)
            message=sender.call_args.args[1]
            self.assertIn('新增：至少 240 行',message)
            self.assertIn('已核验 2/12 周期',message)
            self.assertIn('写入待确认：1 个周期',message)
            self.assertIn('month_k',message)

    def test_missing_or_changed_full_receipts_never_become_zero_write_claims(self):
        plan=dict(holdings=['600519.SH'],securities=[dict(symbol='600519.SH')])
        digest='a'*64
        entry=dict(code='600519.SH',status='SYMBOL_VERIFIED')
        with tempfile.TemporaryDirectory() as tmp:
            stats=receipt_activity(plan,{digest:entry},'holdings',tmp)
            self.assertEqual((stats['unavailable_receipts'],stats['inserted_rows']),(1,0))
            (Path(tmp)/(digest+'.json')).write_text('{}',encoding='utf-8')
            self.assertEqual(receipt_activity(plan,{digest:entry},'holdings',tmp)['unavailable_receipts'],1)

    def test_replayed_or_existing_rows_are_not_claimed_as_new(self):
        plan=dict(holdings=['600519.SH'],securities=[dict(symbol='600519.SH')])
        digest='b'*64
        full=dict(schema='terminal-daily-symbol-result-v1',status='SYMBOL_PARTIAL_REQUIRES_REVIEW',
                  code='600519.SH',trade_day='2026-11-12',plan_sha256='a'*64,bundle_sha256=digest,
                  production_writes=False,cache_cleanup_authorized=False,
                  periods=[dict(table='day_k',status='VERIFIED',source_rows=1,inserted_this_run=0,
                                mutations_this_run=0,production_writes=False)])
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp)/(digest+'.json')).write_text(json.dumps(full),encoding='utf-8')
            stats=receipt_activity(plan,{digest:compact(full)},'holdings',tmp)
            self.assertEqual((stats['symbols_with_verified'],stats['symbols_with_writes'],stats['inserted_rows']),(1,0,0))

    def test_integrated_incomplete_notification_does_not_claim_all_work_finished(self):
        summary=dict(phase='market',trade_day='2026-11-11',total=1,verified=1,review=0,missing=0,
                     status='INCOMPLETE',integrated_recovery=dict(state='INCOMPLETE'),
                     supplement_details=dict(planner_deferred=1,manager_deferred=2,invalid=0,dates=['2026-11-03']),
                     reason='当日全部证券已返回核验结果；日增补漏未全部核验')
        sender=MagicMock()
        with tempfile.TemporaryDirectory() as tmp:
            notify_once(tmp,summary,'secret',sender)
        message=sender.call_args.args[1]
        self.assertIn('补采：未完成',message)
        self.assertIn('未收到回执 0',message)
        self.assertIn('未完成补采窗口 2',message)
        self.assertIn('2026-11-03',message)
        self.assertIn('整体日增：未完成',message)

    def test_supplement_can_be_verified_while_overall_daily_is_incomplete(self):
        summary=dict(phase='market',trade_day='2026-11-11',total=1,verified=0,review=1,missing=0,
                     status='INCOMPLETE',integrated_recovery=dict(state='INCOMPLETE',planner_exit=0,manager_exit=0),
                     reason='原名单待核查')
        sender=MagicMock()
        with tempfile.TemporaryDirectory() as tmp: notify_once(tmp,summary,'secret',sender)
        self.assertIn('补采：已核验',sender.call_args.args[1])
        self.assertIn('整体日增：未完成',sender.call_args.args[1])

    def test_unverified_reference_configuration_still_stops_for_writer_safety(self):
        from historical.hikyuu.ingest import run_daily_automatic_server as module
        from historical.hikyuu.ingest import run_daily_market_delivery as delivery
        import hikyuu_daily_wecom
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with ExitStack() as stack:
                stack.enter_context(patch.dict('sys.modules', {'fcntl':SimpleNamespace(flock=lambda *a:None,LOCK_EX=1,LOCK_NB=2)}))
                stack.enter_context(patch.object(module, 'os', SimpleNamespace(name='posix', geteuid=lambda:0)))
                stack.enter_context(patch.object(module, 'today', return_value=datetime(2026,11,6,15,30,tzinfo=ZONE)))
                stack.enter_context(patch.object(module.signal,'signal'))
                stack.enter_context(patch.object(module,'STOP',False))
                stack.enter_context(patch.object(delivery,'CONTROL',root))
                stack.enter_context(patch.object(module,'wait_for_reference',side_effect=module.ReferenceCoordinationError('REFERENCE_SOURCE_CHANGED')))
                run = stack.enter_context(patch.object(module.subprocess,'run'))
                spawn = stack.enter_context(patch.object(module.subprocess,'Popen'))
                stack.enter_context(patch.object(hikyuu_daily_wecom,'credential_webhook',return_value='secret'))
                send = stack.enter_context(patch.object(hikyuu_daily_wecom,'send_wecom'))
                stack.enter_context(patch('sys.argv',['auto','--launcher',str(root/'run.py')]))
                module.main()
            self.assertEqual(send.call_count,2)
            self.assertIn('REFERENCE_SOURCE_CHANGED',send.call_args_list[0].args[1])
            self.assertIn('未收到回执 未知',send.call_args_list[1].args[1])
            run.assert_not_called()
            spawn.assert_not_called()

    def test_reference_failure_starts_market_and_sends_two_recovery_notifications(self):
        from historical.hikyuu.ingest import run_daily_automatic_server as module
        from historical.hikyuu.ingest import run_daily_market_delivery as delivery
        import hikyuu_daily_wecom
        from types import SimpleNamespace
        sha, day = 'a'*64, '2026-11-06'
        plan = dict(trade_day=day, holdings=['600519.SH'],
                    securities=[dict(symbol='600519.SH'), dict(symbol='000001.SH')])
        entries = {code:dict(code=code, status='SYMBOL_VERIFIED') for code in ('600519.SH','000001.SH')}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/('calendar_'+'b'*64+'.json')).write_text(json.dumps(dict(plan_sha256=sha,trade_day=day)))
            prior = root/'automatic'/day
            prior.mkdir(parents=True)
            for phase, missing in (('holdings', 1), ('market', '未知')):
                (prior/(phase+'-notification.json')).write_text(json.dumps(dict(notification='SENT', missing=missing)))
            worker = MagicMock()
            worker.poll.return_value = None
            reader = SimpleNamespace(entries=entries, refresh=MagicMock())
            def prepare(*_args, **_kwargs):
                (root/('reference_'+day+'.json')).write_text(json.dumps(dict(plan_sha256=sha)))
                (root/('plan_'+sha+'.json')).write_text('{}')
            patches = [patch.dict('sys.modules', {'fcntl':SimpleNamespace(flock=lambda *a:None,LOCK_EX=1,LOCK_NB=2)}),
                 patch.object(module, 'os', SimpleNamespace(name='posix', geteuid=lambda:0)),
                 patch.object(module, 'today', return_value=datetime(2026,11,6,16,0,tzinfo=ZONE)),
                 patch.object(module.signal,'signal'), patch.object(module,'STOP',False),
                 patch.object(delivery,'PLAN_ROOT',root), patch.object(delivery,'CALENDAR_ROOT',root),
                 patch.object(delivery,'RUN_ROOT',root), patch.object(delivery,'CONTROL',root),
                 patch.object(module,'load_plan',return_value=plan), patch.object(module,'load_calendar',return_value={}),
                 patch.object(module,'calendar_status',return_value='OPEN'),
                 patch.object(module,'wait_for_reference',return_value='REFERENCE_RUN_FAILED'),
                 patch.object(module,'retire_previous_receivers'), patch.object(module,'SnapshotReader',return_value=reader),
                 patch.object(module.subprocess,'run',side_effect=prepare),
                 patch.object(module.subprocess,'Popen',return_value=worker),
                 patch.object(hikyuu_daily_wecom,'credential_webhook',return_value='secret'),
                 patch.object(hikyuu_daily_wecom,'send_wecom'),
                 patch('sys.argv',['auto','--launcher',str(root/'run.py')])]
            with ExitStack() as stack:
                mocks = [stack.enter_context(p) for p in patches]
                spawn, send = mocks[-4], mocks[-2]
                self.assertEqual(module.main(), 0)
            spawn.assert_called_once()
            self.assertIn('--reference-status', mocks[-5].call_args.args[0])
            self.assertIn('REFERENCE_RUN_FAILED', mocks[-5].call_args.args[0])
            self.assertEqual(send.call_count, 2)
            for call in send.call_args_list:
                self.assertIn('REFERENCE_RUN_FAILED', call.args[1])
                self.assertIn('新增证券可能遗漏', call.args[1])
            signal = json.loads((prior/'reference-signal.json').read_bytes())
            self.assertEqual(signal['reference_at_plan'], 'REFERENCE_RUN_FAILED')
            self.assertEqual(json.loads((prior/'finished.json').read_bytes())['status'], 'COMPLETED_WITH_REVIEW')

    def test_reference_signal_stays_bound_to_the_frozen_plan_across_retry(self):
        from historical.hikyuu.ingest.run_daily_automatic_server import bind_reference_signal
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            first = bind_reference_signal(root, '2026-11-06', 'a'*64, 'REFERENCE_RUN_FAILED', preexisting_plan=False)
            again = bind_reference_signal(root, '2026-11-06', 'a'*64, 'REFERENCE_RUN_FINISHED', preexisting_plan=True)
            self.assertEqual(first['reference_at_plan'], 'REFERENCE_RUN_FAILED')
            self.assertEqual(again['reference_at_plan'], 'REFERENCE_RUN_FAILED')
            self.assertEqual(again['reference_observed'], 'REFERENCE_RUN_FINISHED')
            with self.assertRaisesRegex(ValueError, 'differs'):
                bind_reference_signal(root, '2026-11-06', 'b'*64, 'REFERENCE_RUN_FINISHED', preexisting_plan=True)
        with tempfile.TemporaryDirectory() as tmp:
            unknown = bind_reference_signal(Path(tmp), '2026-11-06', 'a'*64,
                                            'REFERENCE_RUN_FINISHED', preexisting_plan=True)
            self.assertEqual(unknown['reference_at_plan'], 'REFERENCE_UNKNOWN_AT_PLAN')
        with tempfile.TemporaryDirectory() as tmp:
            after_crash = bind_reference_signal(Path(tmp), '2026-11-06', 'a'*64,
                'REFERENCE_RUN_FINISHED', preexisting_plan=True, plan_status='REFERENCE_RUN_FAILED')
            self.assertEqual(after_crash['reference_at_plan'], 'REFERENCE_RUN_FAILED')

    def test_plan_reference_contains_the_signal_for_the_windows_producer(self):
        from historical.hikyuu.ingest import prepare_daily_market_plan as module
        from types import SimpleNamespace
        sha = 'a'*64
        plan = dict(status='PREPARED_NOT_STARTED', trade_day='2026-11-06', securities=[{}],
                    holdings=[{}], category_counts={'stock':1})
        db = SimpleNamespace(rows=lambda *_:[])
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            root = Path(tmp)
            patches = [patch.object(module, 'os', SimpleNamespace(name='posix', geteuid=lambda:0)),
                       patch.object(module, 'OUTPUT', root), patch.object(module, 'auth_and_db', return_value=({}, db)),
                       patch.object(module, 'build_plan', return_value=plan),
                       patch.object(module, 'persist', return_value=(root/'plan.json', sha)),
                       patch.object(module, 'prepare_handoff'),
                       patch('sys.argv', ['prepare','--trade-day','2026-11-06','--publish-reference',
                                          '--reference-status','REFERENCE_RUN_FAILED'])]
            for item in patches: stack.enter_context(item)
            module.main()
            pointer = json.loads((root/'reference_2026-11-06.json').read_bytes())
            self.assertEqual(pointer['plan_sha256'], sha)
            self.assertEqual(pointer['reference_status'], 'REFERENCE_RUN_FAILED')

    def test_reference_failure_is_reported_even_if_market_plan_creation_also_fails(self):
        from historical.hikyuu.ingest import run_daily_automatic_server as module
        from historical.hikyuu.ingest import run_daily_market_delivery as delivery
        import hikyuu_daily_wecom
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            root = Path(tmp)
            patches = [
                patch.dict('sys.modules', {'fcntl':SimpleNamespace(flock=lambda *a:None,LOCK_EX=1,LOCK_NB=2)}),
                patch.object(module, 'os', SimpleNamespace(name='posix', geteuid=lambda:0)),
                patch.object(module, 'today', return_value=datetime(2026,11,6,16,0,tzinfo=ZONE)),
                patch.object(module.signal, 'signal'), patch.object(module, 'STOP', False),
                patch.object(delivery, 'CONTROL', root), patch.object(delivery, 'PLAN_ROOT', root),
                patch.object(module, 'wait_for_reference', return_value='REFERENCE_RUN_FAILED'),
                patch.object(module.subprocess, 'run', side_effect=RuntimeError('plan unavailable')),
                patch.object(hikyuu_daily_wecom, 'credential_webhook', return_value='secret'),
                patch.object(hikyuu_daily_wecom, 'send_wecom'),
                patch('sys.argv', ['auto','--launcher',str(root/'run.py')]),
            ]
            mocks = [stack.enter_context(item) for item in patches]
            send = mocks[-2]
            self.assertEqual(module.main(), 2)
            self.assertEqual(send.call_count, 2)
            for call in send.call_args_list:
                self.assertIn('REFERENCE_RUN_FAILED', call.args[1])

    def test_server_runs_eight_workers_then_notifies_both_phases_and_drains(self):
        from historical.hikyuu.ingest import run_daily_automatic_server as module
        from historical.hikyuu.ingest import run_daily_market_delivery as delivery
        import hikyuu_daily_wecom
        from types import SimpleNamespace
        sha = 'a'*64
        plan = dict(trade_day='2026-11-06', holdings=['600519.SH'],
                    securities=[dict(symbol='600519.SH'), dict(symbol='000001.SH')])
        entries = {code:dict(code=code, status='SYMBOL_VERIFIED') for code in ('600519.SH','000001.SH')}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/('reference_2026-11-06.json')).write_text(json.dumps(dict(plan_sha256=sha)))
            (root/('plan_'+sha+'.json')).write_text('{}')
            (root/('calendar_'+'b'*64+'.json')).write_text(json.dumps(dict(plan_sha256=sha,trade_day='2026-11-06')))
            worker = MagicMock()
            worker.poll.return_value = None
            reader = SimpleNamespace(entries=entries, refresh=MagicMock())
            patches = [patch.dict('sys.modules', {'fcntl':SimpleNamespace(flock=lambda *a:None,LOCK_EX=1,LOCK_NB=2)}),
                 patch.object(module, 'os', SimpleNamespace(name='posix', geteuid=lambda:0)),
                 patch.object(module, 'today', return_value=datetime(2026,11,6,15,30,tzinfo=ZONE)),
                 patch.object(module.signal,'signal'), patch.object(module,'STOP',False),
                 patch.object(delivery,'PLAN_ROOT',root), patch.object(delivery,'CALENDAR_ROOT',root),
                 patch.object(delivery,'RUN_ROOT',root), patch.object(delivery,'CONTROL',root),
                 patch.object(module,'load_plan',return_value=plan), patch.object(module,'load_calendar',return_value={}),
                 patch.object(module,'calendar_status',return_value='OPEN'),
                 patch.object(module,'wait_for_reference',return_value='REFERENCE_RUN_FINISHED'),
                 patch.object(module,'retire_previous_receivers'), patch.object(module,'SnapshotReader',return_value=reader),
                 patch.object(module.subprocess,'run'), patch.object(module.subprocess,'Popen',return_value=worker),
                 patch.object(hikyuu_daily_wecom,'credential_webhook',return_value='secret'),
                 patch.object(hikyuu_daily_wecom,'send_wecom'),
                 patch('sys.argv',['auto','--launcher',str(root/'run.py')])]
            with ExitStack() as stack:
                mocks = [stack.enter_context(p) for p in patches]
                spawn, send = mocks[-4], mocks[-2]
                module.main()
            self.assertEqual(send.call_count,2)
            self.assertEqual(spawn.call_args.args[0][-2:], ['--workers','8'])
            worker.terminate.assert_called_once()
            worker.wait.assert_called_once()
            self.assertTrue((root/'automatic/2026-11-06/finished.json').is_file())

    def test_phase_summary_never_confuses_upload_with_verified_publication(self):
        plan = dict(trade_day='2026-11-06', holdings=['600519.SH'],
                    securities=[dict(symbol='600519.SH'), dict(symbol='000001.SH')])
        entries = {'a': dict(code='600519.SH', status='SYMBOL_VERIFIED')}
        self.assertEqual(summarize(plan, entries, 'holdings')['missing'], 0)
        self.assertEqual(summarize(plan, entries, 'market')['missing'], 1)
        entries['b'] = dict(code='000001.SH', status='SYMBOL_PARTIAL_REQUIRES_REVIEW')
        result = summarize(plan, entries, 'market')
        self.assertEqual((result['verified'], result['review'], result['missing']), (1, 1, 0))
        entries['c'] = dict(code='600519.SH', status='SYMBOL_REQUIRES_REVIEW')
        self.assertEqual(summarize(plan, entries, 'holdings')['review'], 1)

    def test_two_notifications_are_durable_and_replay_does_not_resend(self):
        summary = dict(trade_day='2026-11-06', total=26, verified=25, review=1, missing=0)
        sender = MagicMock()
        with tempfile.TemporaryDirectory() as tmp:
            for _ in range(2):
                for phase in ('holdings', 'market'):
                    self.assertEqual(notify_once(tmp, dict(summary, phase=phase), 'secret', sender)['notification'], 'SENT')
            self.assertEqual(sender.call_count, 2)
            self.assertIn('持仓股', sender.call_args_list[0].args[1])
            self.assertIn('全市场', sender.call_args_list[1].args[1])
            self.assertNotIn('secret', (Path(tmp)/'holdings-notification.json').read_text())

    def test_notification_exposes_both_frozen_catalog_and_new_failure(self):
        sender = MagicMock()
        summary = dict(phase='market', trade_day='2026-11-06', total=2, verified=2, review=0, missing=0,
                       reference_status='REFERENCE_UNKNOWN_AT_PLAN', reference_observed='REFERENCE_RUN_FAILED')
        with tempfile.TemporaryDirectory() as tmp:
            notify_once(tmp, summary, 'secret', sender)
        self.assertIn('REFERENCE_UNKNOWN_AT_PLAN', sender.call_args.args[1])
        self.assertIn('REFERENCE_RUN_FAILED', sender.call_args.args[1])

    def test_ambiguous_notification_is_not_sent_twice(self):
        sender = MagicMock(side_effect=TimeoutError('secret must not leak'))
        summary = dict(phase='holdings', trade_day='2026-11-06', total=26, verified=0, review=0, missing=26)
        with tempfile.TemporaryDirectory() as tmp:
            first = notify_once(tmp, summary, 'secret', sender)
            self.assertEqual(first['notification'], 'SEND_FAILED_OR_UNKNOWN')
            self.assertEqual(notify_once(tmp, summary, 'secret', sender), first)
            self.assertEqual(sender.call_count, 1)
            self.assertNotIn('secret', (Path(tmp)/'holdings-notification.json').read_text())

    def test_empty_or_missing_calendar_never_authorizes_capture(self):
        class API:
            def get_trading_calendar(self, *a): return []
            def get_trading_dates(self, *a): return []
        evidence = capture_calendar(API(), '2026-11-06', datetime(2026,11,6,15,30,tzinfo=ZONE))
        self.assertEqual(calendar_status(evidence), 'CALENDAR_UNCONFIRMED')

    def test_only_previous_daily_units_are_retired(self):
        output = ('hikyuu-daily-remaining-20261105-stream-123.service loaded active running\n'
                  'hikyuu-market-quarter-579ab228f75c.service loaded active running\n'
                  'hikyuu-daily-remaining-20261106-stream-456.service loaded active running\n')
        with patch('historical.hikyuu.ingest.run_daily_automatic_server.subprocess.check_output', side_effect=[output,'0']), \
             patch('historical.hikyuu.ingest.run_daily_automatic_server.subprocess.run') as run:
            retire_previous_receivers('2026-11-06')
        self.assertEqual(run.call_count, 1)
        self.assertEqual(run.call_args.args[0][-1], 'hikyuu-daily-remaining-20261105-stream-123.service')

    def test_windows_phase_commands_wait_for_holdings_before_remaining(self):
        self._check_phase_commands(0)

    def test_windows_does_not_continue_after_incomplete_holdings(self):
        self._check_phase_commands(2)

    def _check_phase_commands(self, holdings_exit):
        from historical.hikyuu.ingest import run_daily_automatic_capture as module
        from historical.hikyuu.ingest.daily_market_calendar_bundle import encode
        from types import ModuleType
        class API:
            def get_trading_calendar(self, *a): return ['20261106']
            def get_trading_dates(self, *a): return [int(datetime(2026,11,6,tzinfo=ZONE).timestamp()*1000)]
        import hashlib
        sha = 'a'*64
        payload = encode(capture_calendar(API(), '2026-11-06', datetime(2026,11,6,15,30,tzinfo=ZONE)), sha)
        cal_sha = hashlib.sha256(payload).hexdigest()
        config = MagicMock(remote_root='/delivery/qmt_kline')
        transport_name = 'historical.qmt_kline.delivery.windows_daily_sftp_cli'
        transport = ModuleType(transport_name)
        transport.config_from_environment = MagicMock(return_value=config)
        transport.connect_sftp = MagicMock(side_effect=lambda c:(MagicMock(),MagicMock()))
        calls = []
        def run(command, **kwargs):
            calls.append(command)
            result = MagicMock(returncode=holdings_exit if '--phase' in command else 0)
            result.stdout = json.dumps(dict(status='DAILY_MARKET_CALENDAR_CAPTURED_NO_DB_WRITES',
                                           plan_sha256=sha, calendar_sha256=cal_sha))
            return result
        reference = json.dumps(dict(trade_day='2026-11-06', reference_status='REFERENCE_RUN_FAILED')).encode()
        printed = io.StringIO()
        with patch.object(module, 'today', return_value=datetime(2026,11,6,15,30,tzinfo=ZONE)), \
             patch.object(module, 'read_remote', side_effect=[reference, payload]), \
             patch.object(module, 'write_remote') as write, patch.object(module, 'ensure_dir'), \
             patch.object(module.subprocess, 'run', side_effect=run), \
             patch.dict('sys.modules', {transport_name:transport}), \
             patch('sys.argv', ['auto', '--launcher','run.py','--terminal','terminal']), \
             patch('sys.stdout', printed):
            if holdings_exit:
                with self.assertRaisesRegex(RuntimeError, 'Capture phase incomplete'):
                    module.main()
            else:
                module.main()
        self.assertEqual([c[c.index('--phase')+1] for c in calls[1:]],
                         ['holdings'] if holdings_exit else ['holdings','remaining'])
        self.assertIn('--max-inflight', calls[1])
        self.assertIn('--require-same-day', calls[1])
        self.assertEqual(write.call_count, 1 if holdings_exit else 2)
        self.assertIn('AUTOMATIC_REFERENCE_SIGNAL_RECEIVED', printed.getvalue())
        self.assertIn('REFERENCE_RUN_FAILED', printed.getvalue())


if __name__ == '__main__': unittest.main()
