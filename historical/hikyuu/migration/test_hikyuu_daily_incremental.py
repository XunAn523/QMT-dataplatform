"""Unit tests for the registry-driven Hikyuu daily path."""
import datetime as dt
from contextlib import nullcontext
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from hikyuu_daily_incremental import (
    accepted_daily_dates, capture_equity_period, capture_index_period, console,
    client_sample_cases, encode_index_bar, encode_rowbinary, enabled_periods,
    epoch_from_stamp, load_plan, load_registry, outside_equity_scope,
    qmt_converted, qmt_relation, expected_index_stamps, selected_closed_period,
    strict_day,
    tdx_closed_period_dates, tdx_daily_dates)
from diagnose_hikyuu_daily_equity_scope import diagnose
from prepare_hikyuu_daily_incremental import partition_daily_dates
from publish_hikyuu_daily_incremental import insert_or_reuse
from run_hikyuu_daily_incremental import (
    compact_periods, daily_run_lock, main as runner_main, pending_source_dates, run,
    sync_reference_updates)


class FakeRows:
    def __init__(self, rows):
        self.value = rows
        self.sql = None

    def rows(self, sql):
        self.sql = sql
        return self.value


class FakeIndexAPI:
    def __init__(self, bars):
        self.bars = bars

    def get_index_bars(self, *_args):
        return self.bars

    def disconnect(self):
        pass


class FakeEquityAPI(FakeIndexAPI):
    def get_security_bars(self, *_args):
        return self.bars


class DailyIncrementalTests(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch('run_hikyuu_daily_incremental.sync_stock_directory',
                             return_value={'production_writes': False, 'inserted_rows': 0})
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_client_samples_use_exact_identity_reads(self):
        class SampleDB:
            def __init__(self):
                self.queries = []

            def rows(self, sql):
                self.queries.append(sql)
                if 'FROM hku_base.stock' in sql:
                    return [
                        {'market': 'SH', 'code': '600000',
                         'identity_class': 'equity'},
                        {'market': 'SH', 'code': '600001',
                         'identity_class': 'equity'},
                        {'market': 'SH', 'code': '000001',
                         'identity_class': 'index'},
                    ]
                if "code='600000'" in sql:
                    return []
                code = '600001' if "code='600001'" in sql else '000001'
                return [dict(market='SH', code=code, date=1792108800,
                             open=1, high=2, low=1, close=2,
                             amount=3, volume=4)]

        db = SampleDB()
        period = {'name': '15MIN', 'target_table': 'min15_k'}

        cases, expected = client_sample_cases(db, [period])

        self.assertEqual(len(cases), 2)
        self.assertEqual(len(expected['min15_k']), 2)
        kline_queries = [query for query in db.queries
                         if 'FROM hku_data.min15_k' in query]
        self.assertEqual(len(kline_queries), 3)
        self.assertTrue(all(' INNER JOIN ' not in query
                            and "WHERE market='SH' AND code='" in query
                            for query in kline_queries))

    def test_daily_run_lock_is_portable_for_unit_tests(self):
        with mock.patch('run_hikyuu_daily_incremental.os.name', 'nt'):
            with daily_run_lock():
                pass

    def test_runner_compacts_zero_periods_but_keeps_exceptions(self):
        self.assertEqual(compact_periods({
            'DAY': {'stock_rows': 0, 'index_rows': 0},
            '1MIN': {'stock_rows': 2, 'index_rows': 1},
            '5MIN': {'stock_rows': 0, 'index_rows': 0,
                     'index_exceptions': 1},
        }), {
            '1MIN': {'stock_rows': 2, 'index_rows': 1},
            '5MIN': {'stock_rows': 0, 'index_rows': 0,
                     'index_exceptions': 1},
        })

    def test_registry_enables_all_reviewed_direct_periods(self):
        registry = load_registry()
        self.assertEqual([row['name'] for row in enabled_periods(registry)],
                         ['DAY', '1MIN', '5MIN', 'WEEK', 'MONTH', 'QUARTER',
                          'YEAR', '15MIN', '30MIN', '60MIN'])
        self.assertTrue(all(row['handler'] == 'HIKYUU_OFFICIAL_TDX'
                            and 'qmt_table' not in row
                            for row in enabled_periods(registry)))
        disabled = [row for row in registry['periods'] if not row['enabled']]
        self.assertTrue(disabled)
        self.assertFalse(registry['local_kline_aggregation_allowed'])
        self.assertFalse(any(row['handler'].startswith('DERIVED_FROM_')
                             for row in disabled))
        self.assertEqual(
            {row['name'] for row in disabled
             if row['handler'] == 'NO_APPROVED_DIRECT_SOURCE'},
            {'HALFYEAR', '2HOUR'})

    def test_registry_rejects_local_kline_aggregation(self):
        registry = load_registry()
        registry['periods'][3]['handler'] = 'DERIVED_FROM_DAY'
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'periods.json'
            path.write_text(json.dumps(registry), encoding='utf-8')
            with self.assertRaisesRegex(ValueError, 'aggregation is forbidden'):
                load_registry(path)

    def test_registry_rejects_wrong_direct_tdx_category(self):
        registry = load_registry()
        registry['periods'][3]['tdx_category'] = 9
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'periods.json'
            path.write_text(json.dumps(registry), encoding='utf-8')
            with self.assertRaisesRegex(ValueError, 'Unsafe direct-period'):
                load_registry(path)

    def test_daily_boundary_rejects_history_and_bad_text(self):
        self.assertEqual(strict_day('2026-10-10'), dt.date(2026, 10, 10))
        for value in ('2026-10-09', '20261010', 'tomorrow'):
            with self.assertRaises(ValueError):
                strict_day(value)

    def test_legacy_qmt_receipt_relation_remains_auditable(self):
        period = {'qmt_table': 'qmt_kline_1m_raw'}
        relation = qmt_relation(period, '2026-10-15')
        self.assertIn('qmt_kline_1m_raw', relation)
        self.assertIn("trade_date=toDate('2026-10-15')", relation)
        self.assertIn("adjustment='none'", relation)
        self.assertIn("='PUBLISHED'", relation)
        converted = qmt_converted(relation)
        self.assertIn('toUInt32(floor(open*1000+0.5))', converted)
        self.assertIn('toUInt64(volume*1000)', converted)

    def test_outside_equity_scope_reports_classified_examples(self):
        period = {'qmt_table': 'qmt_kline_1d_raw'}
        db = FakeRows([dict(market='BJ', code='920999',
                            classification='MISSING_METADATA', name='', total=1)])
        result = outside_equity_scope(db, period, '2026-10-15')
        self.assertEqual(result, dict(
            total=1, examples=[dict(market='BJ', code='920999',
                                   classification='MISSING_METADATA', name='')]))
        self.assertIn('LIMIT 3', db.sql)
        self.assertIn('s.type NOT IN (1,8,9,11)', db.sql)

    def test_scope_diagnosis_is_read_only_and_concise(self):
        outside = dict(total=1, examples=[dict(
            market='BJ', code='920999', classification='MISSING_METADATA',
            name='')])
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, mock.patch(
                'diagnose_hikyuu_daily_equity_scope.CONTROL',
                Path(directory)), mock.patch(
                'diagnose_hikyuu_daily_equity_scope.durable_json'), mock.patch(
                'diagnose_hikyuu_daily_equity_scope.auth_and_db',
                return_value=({}, object())), mock.patch(
                'diagnose_hikyuu_daily_equity_scope.accepted_daily_dates',
                return_value=['2026-10-15']), mock.patch(
                'diagnose_hikyuu_daily_equity_scope.load_registry',
                return_value={}), mock.patch(
                'diagnose_hikyuu_daily_equity_scope.enabled_periods',
                return_value=[{'name': 'DAY'}]), mock.patch(
                'diagnose_hikyuu_daily_equity_scope.outside_equity_scope',
                return_value=outside):
            report = diagnose(emit=False)
        self.assertEqual(
            report['status'], 'HIKYUU_DAILY_EQUITY_SCOPE_DIAGNOSED_NO_WRITES')
        self.assertFalse(report['production_writes'])
        self.assertEqual(report['outside_observations_by_period'], {'DAY': 1})
        self.assertEqual(len(report['outside_identity_examples']), 1)

    def test_accepted_dates_require_one_published_daily_run(self):
        db = FakeRows([
            {'day': '2026-10-12', 'published_runs': 1},
            {'day': '2026-10-13', 'published_runs': 1},
        ])
        self.assertEqual(accepted_daily_dates(db, '2026-10-15'),
                         ['2026-10-12', '2026-10-13'])
        self.assertIn("task_kind='DAILY'", db.sql)
        with self.assertRaises(ValueError):
            accepted_daily_dates(FakeRows([
                {'day': '2026-10-12', 'published_runs': 2}]), '2026-10-15')

    def test_tdx_calendar_uses_joint_official_sentinels(self):
        bars = [dict(year=2026, month=10, day=16),
                dict(year=2026, month=10, day=19)]
        self.assertEqual(tdx_daily_dates(FakeIndexAPI(bars), '2026-10-19'),
                         ['2026-10-16', '2026-10-19'])

    def test_long_period_candidates_exclude_open_period(self):
        bars = [
            dict(year=2026, month=10, day=9),
            dict(year=2026, month=10, day=16),
            dict(year=2026, month=10, day=19),
        ]
        period = next(row for row in enabled_periods(load_registry())
                      if row['name'] == 'WEEK')
        self.assertEqual(tdx_closed_period_dates(
            FakeIndexAPI(bars), period, '2026-10-19'), ['2026-10-16'])

    def test_daily_prepare_selects_only_dates_after_accepted_watermark(self):
        released = ['2026-10-12', '2026-10-13', '2026-10-14',
                    '2026-10-15', '2026-10-16']
        self.assertEqual(partition_daily_dates(
            released, released, 20261016, dt.date(2026, 10, 17)), [])
        self.assertEqual(partition_daily_dates(
            released + ['2026-10-19'], released, 20261016,
            dt.date(2026, 10, 19)), ['2026-10-19'])
        with self.assertRaisesRegex(ValueError, 'calendar'):
            partition_daily_dates(
                ['2026-10-10', *released], released, 20261016,
                dt.date(2026, 10, 17))

    def test_index_encoding_uses_official_truncation_and_target_layout(self):
        bar = dict(year=2026, month=10, day=15, hour=15, minute=0,
                   open=10.1239, high=10.2, low=10.0, close=10.1,
                   amount=1234.9, vol=56.7)
        row, exception, stamp = encode_index_bar(
            '1MIN', 'SH', '000001', bar, {'2026-10-15'})
        self.assertIsNone(exception)
        self.assertEqual(stamp, 202610151500)
        self.assertEqual(row['open'], 10123)
        self.assertEqual(row['amount'], 1234)
        self.assertEqual(row['volume'], 56700)
        self.assertEqual(row['date'], epoch_from_stamp(stamp))
        self.assertEqual(len(encode_rowbinary(row, 'DAY')), 44)
        self.assertEqual(len(encode_rowbinary(row, '1MIN')), 46)

    def test_raw_tdx_relational_exceptions_are_retained_and_reported(self):
        bar = dict(year=2026, month=10, day=15, hour=15, minute=0,
                   open=10, high=11, low=9, close=11.1, amount=1, vol=1)
        _, exception, _ = encode_index_bar(
            '1MIN', 'SH', '000001', bar, {'2026-10-15'})
        self.assertEqual(exception['direction'], 'close_above_high')
        _, day_exception, _ = encode_index_bar(
            'DAY', 'SH', '000001', bar, {'2026-10-15'})
        self.assertEqual(day_exception['issues'], ['close_above_high'])
        bar['minute'] = 59
        _, minute_exception, _ = encode_index_bar(
            '5MIN', 'SH', '000001', bar, {'2026-10-15'})
        self.assertEqual(minute_exception['direction'], 'close_above_high')

    def test_native_intraday_clocks_and_long_period_closure(self):
        day = '2026-10-19'
        self.assertEqual(len(expected_index_stamps('15MIN', day)), 16)
        self.assertEqual(len(expected_index_stamps('30MIN', day)), 8)
        self.assertEqual(expected_index_stamps('60MIN', day), {
            202610191030, 202610191130, 202610191400, 202610191500})
        self.assertTrue(selected_closed_period(
            'WEEK', dt.date(2026, 10, 16), dt.date(2026, 10, 19)))
        self.assertFalse(selected_closed_period(
            'WEEK', dt.date(2026, 10, 19), dt.date(2026, 10, 19)))
        self.assertFalse(selected_closed_period(
            'MONTH', dt.date(2026, 10, 16), dt.date(2026, 10, 19)))
        self.assertTrue(selected_closed_period(
            'MONTH', dt.date(2026, 9, 30), dt.date(2026, 10, 19)))

    def test_partial_index_session_is_rejected(self):
        bars = []
        moment = dt.datetime(2026, 10, 15, 9, 31)
        for index in range(239):
            value = moment + dt.timedelta(minutes=index)
            bars.append(dict(year=value.year, month=value.month, day=value.day,
                             hour=value.hour, minute=value.minute,
                             open=10, high=11, low=9, close=10,
                             amount=1, vol=1))
        period = next(row for row in enabled_periods(load_registry())
                      if row['name'] == '1MIN')
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            with self.assertRaisesRegex(ValueError, 'coverage is partial'):
                capture_index_period(FakeIndexAPI(bars), period,
                                     ['2026-10-15'], [('SH', '000001')],
                                     Path(directory))

    def test_equity_source_is_pinned_from_tdx_rowbinary(self):
        bars = []
        for start in (dt.datetime(2026, 10, 15, 9, 31),
                      dt.datetime(2026, 10, 15, 13, 1)):
            for index in range(120):
                value = start + dt.timedelta(minutes=index)
                bars.append(dict(year=value.year, month=value.month, day=value.day,
                                 hour=value.hour, minute=value.minute,
                                 open=10, high=11, low=9, close=10,
                                 amount=1, vol=1))
        period = next(row for row in enabled_periods(load_registry())
                      if row['name'] == '1MIN')
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            result = capture_equity_period(
                FakeEquityAPI(bars), period, ['2026-10-15'],
                [('SH', '600000', 1)], Path(directory))
            item = result['files'][0]
            self.assertEqual(item['rows'], 240)
            self.assertEqual(item['bytes'], 240 * 46)
            self.assertEqual(item['rows_by_market'], {'SH': 240})
            self.assertEqual(result['source_statuses'], {'BARS': 1})

    def test_equity_ohlc_exception_is_retained_from_trusted_tdx_source(self):
        bars = [dict(year=2026, month=10, day=15, hour=15, minute=0,
                     open=10, high=11, low=9, close=12, amount=1, vol=1)]
        period = next(row for row in enabled_periods(load_registry())
                      if row['name'] == 'DAY')
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            result = capture_equity_period(
                FakeEquityAPI(bars), period, ['2026-10-15'],
                [('SH', '600000', 1)], Path(directory))
        self.assertEqual(result['exception_rows'], 1)
        self.assertEqual(result['exception_examples'][0]['direction'],
                         'close_above_high')

    def test_equity_parallel_capture_uses_isolated_tdx_sessions(self):
        bar = dict(year=2026, month=10, day=15,
                   open=10, high=11, low=9, close=10, amount=1, vol=1)
        period = next(row for row in enabled_periods(load_registry())
                      if row['name'] == 'DAY')
        sessions = []

        class Session(FakeEquityAPI):
            def __init__(self):
                super().__init__([bar])
                self.closed = False

            def disconnect(self):
                self.closed = True

        def connector():
            session = Session()
            sessions.append(session)
            return session

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            result = capture_equity_period(
                None, period, ['2026-10-15'],
                [('SH', '600000', 1), ('SZ', '000001', 1)],
                Path(directory), workers=2, connector=connector)
        self.assertEqual(result['files'][0]['rows'], 2)
        self.assertEqual(result['source_workers'], 2)
        self.assertGreaterEqual(len(sessions), 1)
        self.assertLessEqual(len(sessions), 2)
        self.assertTrue(all(session.closed for session in sessions))

    def test_journal_never_blindly_resends(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            marker = Path(directory) / 'attempt.json'
            sent = []
            save = lambda path, value: path.write_text(json.dumps(value))
            with mock.patch('publish_hikyuu_daily_incremental.durable_json',
                            side_effect=save):
                self.assertEqual(insert_or_reuse(
                    marker, 'EXACT', 'a' * 64, sent.append), 'REUSED')
                self.assertFalse(marker.exists())
                self.assertEqual(insert_or_reuse(
                    marker, 'EMPTY', 'b' * 64, sent.append), 'INSERTED')
                self.assertTrue(marker.exists())
                self.assertEqual(len(sent), 1)
                with self.assertRaises(ValueError):
                    insert_or_reuse(marker, 'EMPTY', 'b' * 64, sent.append)
                with self.assertRaises(ValueError):
                    insert_or_reuse(marker, 'CONFLICT', 'b' * 64, sent.append)

    def test_load_plan_pins_plan_and_candidate_files(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory).resolve()
            candidate = root / 'index-day-2026-10-15.rowbinary'
            candidate.write_bytes(b'candidate')
            plan = {
                'schema_version': 1,
                'report_directory': str(root),
                'periods': [{
                    'index': {'files': [{
                        'file': candidate.name, 'bytes': len(b'candidate'),
                        'sha256': hashlib.sha256(b'candidate').hexdigest()}]}}],
            }
            (root / 'plan.json').write_text(
                json.dumps(plan, ensure_ascii=False, indent=2), encoding='utf-8')
            digest = hashlib.sha256((root / 'plan.json').read_bytes()).hexdigest()
            (root / 'report.json').write_text(
                json.dumps({'plan_sha256': digest}), encoding='utf-8')
            loaded, _ = load_plan(root)
            self.assertEqual(loaded, plan)
            candidate.write_bytes(b'changed')
            with self.assertRaises(ValueError):
                load_plan(root)

    def test_runner_only_publishes_a_ready_plan_when_execute_is_explicit(self):
        prepared = dict(
            status='HIKYUU_DAILY_PLAN_READY_NO_WRITES',
            accepted_dates=['2026-10-15'], periods={}, metadata={'ready': True},
            plan_sha256='a' * 64, report_directory='/plan')
        published = dict(
            status='HIKYUU_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED',
            production_writes=True, accepted_dates=['2026-10-15'], periods={},
            metadata={'ready': True}, completed_steps=6, inserted_steps=3,
            reused_steps=3, client_sample_rows=3,
            market_last_date={'SH': 20261015}, plan_sha256='a' * 64,
            report_directory='/publish')
        reference = dict(
            status='HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED',
            production_writes=True, weight_inserted_rows=2,
            weight_updated_rows=0, finance_inserted_rows=3,
            finance_updated_rows=1, finance_held_invalid_rows=1,
            completed_writes=3, plan_sha256='c' * 64,
            report_directory='/reference')
        with mock.patch('run_hikyuu_daily_incremental.prepare',
                        return_value=prepared), mock.patch(
                            'run_hikyuu_daily_incremental.publish',
                            return_value=published) as publisher, mock.patch(
                                'run_hikyuu_daily_incremental.sync_reference_updates',
                                return_value=reference) as references:
            self.assertEqual(run(execute=False)['status'], prepared['status'])
            publisher.assert_not_called()
            references.assert_not_called()
            result = run(execute=True)
            self.assertEqual(result['status'], published['status'])
            self.assertTrue(result['production_writes'])
            self.assertEqual(result['reference_updates']['finance_inserted_rows'], 3)
            publisher.assert_called_once_with('/plan', emit=False)
            references.assert_called_once_with()

    def test_runner_treats_no_new_date_as_successful_noop(self):
        prepared = dict(
            status='HIKYUU_DAILY_NO_NEW_KLINE_DATES_METADATA_VERIFIED_NO_WRITES',
            accepted_dates=[], periods={}, metadata={'ready': True},
            plan_sha256='b' * 64, report_directory='/plan')
        reference = dict(
            status='HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED',
            production_writes=False, weight_inserted_rows=0,
            weight_updated_rows=0, finance_inserted_rows=0,
            finance_updated_rows=0, finance_held_invalid_rows=1,
            completed_writes=0, plan_sha256='c' * 64,
            report_directory='/reference')
        with mock.patch('run_hikyuu_daily_incremental.prepare',
                        return_value=prepared), mock.patch(
                            'run_hikyuu_daily_incremental.publish') as publisher, mock.patch(
                                'run_hikyuu_daily_incremental.sync_reference_updates',
                                return_value=reference):
            self.assertEqual(run(execute=True)['status'], prepared['status'])
            publisher.assert_not_called()

    def test_runner_publishes_metadata_when_there_is_no_new_kline_date(self):
        prepared = dict(
            status='HIKYUU_DAILY_NO_NEW_KLINE_DATES_METADATA_VERIFIED_NO_WRITES',
            accepted_dates=[], periods={}, metadata={'ready': True},
            plan_sha256='b' * 64, report_directory='/plan')
        reference = dict(
            status='HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED',
            production_writes=True, weight_inserted_rows=37,
            weight_updated_rows=0, finance_inserted_rows=50,
            finance_updated_rows=2, finance_held_invalid_rows=36,
            completed_writes=3, plan_sha256='c' * 64,
            report_directory='/reference')
        with mock.patch('run_hikyuu_daily_incremental.prepare',
                        return_value=prepared), mock.patch(
                            'run_hikyuu_daily_incremental.publish') as publisher, mock.patch(
                                'run_hikyuu_daily_incremental.sync_reference_updates',
                                return_value=reference):
            result = run(execute=True)
        self.assertEqual(
            result['status'],
            'HIKYUU_DAILY_METADATA_PUBLISHED_AND_EXACTLY_VERIFIED')
        self.assertTrue(result['production_writes'])
        self.assertEqual(result['reference_updates']['weight_inserted_rows'], 37)
        publisher.assert_not_called()

    def test_reference_sync_publishes_only_the_plan_it_just_pinned(self):
        db = object()
        plan = {'report_directory': '/reference-plan'}
        published = {'status': 'EXACT'}
        with mock.patch('run_hikyuu_daily_incremental.auth_and_db',
                        return_value=({}, db)), mock.patch(
                            'run_hikyuu_daily_incremental.reference_writer_lock',
                            return_value=nullcontext()), mock.patch(
                            'run_hikyuu_daily_incremental.preflight_reference_updates',
                            return_value=plan) as preflight, mock.patch(
                                'run_hikyuu_daily_incremental.publish_reference_updates',
                                return_value=published) as publisher:
            self.assertIs(sync_reference_updates(), published)
        preflight.assert_called_once_with(db)
        publisher.assert_called_once_with(db, '/reference-plan')

    def test_runner_reports_reference_writes_when_kline_plan_still_blocks(self):
        prepared = dict(
            status='HIKYUU_DAILY_PLAN_REVIEW_REQUIRED_NO_WRITES',
            accepted_dates=[], periods={}, metadata={'ready': False},
            plan_sha256='b' * 64, report_directory='/plan')
        reference = dict(
            status='HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED',
            production_writes=True, weight_inserted_rows=1,
            weight_updated_rows=0, finance_inserted_rows=0,
            finance_updated_rows=0, finance_held_invalid_rows=0,
            completed_writes=1, plan_sha256='c' * 64,
            report_directory='/reference')
        with mock.patch('run_hikyuu_daily_incremental.prepare',
                        return_value=prepared), mock.patch(
                            'run_hikyuu_daily_incremental.sync_reference_updates',
                            return_value=reference), mock.patch(
                                'run_hikyuu_daily_incremental.publish') as publisher:
            result = run(execute=True)
        self.assertEqual(
            result['status'], 'HIKYUU_DAILY_NOT_PUBLISHED_PLAN_REQUIRES_REVIEW')
        self.assertTrue(result['production_writes'])
        publisher.assert_not_called()

    def test_runner_exception_is_reported_and_notified_without_rerun(self):
        output = io.StringIO()
        notification = {'wecom_notification': 'SENT'}
        with mock.patch('run_hikyuu_daily_incremental.run',
                        side_effect=RuntimeError('stopped')), mock.patch(
                            'run_hikyuu_daily_incremental.notify_result',
                            return_value=notification) as notifier, mock.patch(
                                'sys.argv', ['runner', '--execute']), mock.patch(
                                    'sys.stdout', output):
            self.assertEqual(runner_main(), 1)
        report = json.loads(output.getvalue())
        self.assertEqual(report['status'],
                         'HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW')
        self.assertTrue(report['do_not_rerun'])
        self.assertEqual(report['error_type'], 'RuntimeError')
        self.assertEqual(report['wecom_notification'], 'SENT')
        notifier.assert_called_once()
        self.assertTrue(notifier.call_args.kwargs['execute'])

    def test_lightweight_source_probe_does_not_prepare_or_publish(self):
        source = ['2026-10-12', '2026-10-13']
        accepted = {'dates': ['2026-10-12']}
        with mock.patch('run_hikyuu_daily_incremental.auth_and_db',
                        return_value=({}, object())), mock.patch(
                            'run_hikyuu_daily_incremental.connect_tdx',
                            return_value=FakeIndexAPI([])), mock.patch(
                            'run_hikyuu_daily_incremental.tdx_daily_dates',
                            return_value=source), mock.patch(
                                'run_hikyuu_daily_incremental.tdx_dates_ready',
                                return_value=True), mock.patch(
                                'run_hikyuu_daily_incremental.market_watermark',
                                return_value=({'BJ': 20261012}, 20261012)), mock.patch(
                                    'audit_hikyuu_daily_release.accepted_daily_release',
                                    return_value=accepted):
            self.assertEqual(pending_source_dates('2026-10-13'),
                             ['2026-10-13'])

    def test_source_probe_pending_is_silent_and_uses_distinct_exit(self):
        output = io.StringIO()
        with mock.patch('run_hikyuu_daily_incremental.pending_source_dates',
                        return_value=[]), mock.patch(
                            'run_hikyuu_daily_incremental.run') as runner, mock.patch(
                                'sys.argv', ['runner', '--source-probe']), mock.patch(
                                    'sys.stdout', output):
            self.assertEqual(runner_main(), 3)
        self.assertEqual(output.getvalue(), '')
        runner.assert_not_called()

    def test_console_reduces_metadata_to_one_readiness_flag(self):
        output = io.StringIO()
        with mock.patch('sys.stdout', output):
            console(dict(status='OK', production_writes=False,
                         metadata={'ready': True,
                                   'large': {'rows': list(range(50))}}))
        value = json.loads(output.getvalue())
        self.assertIs(value['metadata_ready'], True)
        self.assertNotIn('metadata', value)

    def test_console_omits_zero_periods(self):
        output = io.StringIO()
        with mock.patch('sys.stdout', output):
            console(dict(status='OK', production_writes=False, periods={
                'DAY': dict(stock_rows=0, index_rows=0),
                'WEEK': dict(stock_rows=2, index_rows=1),
                'MONTH': dict(stock_rows=0, index_rows=0),
            }))
        value = json.loads(output.getvalue())
        self.assertEqual(value['periods'], {
            'WEEK': {'stock_rows': 2, 'index_rows': 1}})


if __name__ == '__main__':
    unittest.main()
