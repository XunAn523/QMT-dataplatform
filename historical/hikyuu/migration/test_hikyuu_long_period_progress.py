"""Published native bars must not be replaced by a later TDX snapshot."""
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

from audit_hikyuu_daily_release import validate_daily_publish
from hikyuu_daily_incremental import enabled_periods, load_plan, load_registry
import prepare_hikyuu_daily_incremental as planner
import prepare_hikyuu_direct_tdx_backfill as backfill
import publish_hikyuu_daily_incremental as publisher
from test_hikyuu_long_period_readiness import October19API, RELEASED, bars_for


def write_json(path, value):
    path.write_text(json.dumps(value), encoding='utf-8')


def baseline_receipts(root):
    directory = root / 'preflight_test'
    directory.mkdir(parents=True)
    plan = dict(
        schema_version=1,
        status='HIKYUU_DIRECT_TDX_BACKFILL_PLAN_VERIFIED_NO_WRITES',
        production_writes=False, source_policy=backfill.SOURCE_POLICY,
        local_kline_aggregation_allowed=False, target_start='2024-03-07',
        captured_through='2026-10-16', report_directory=str(directory.resolve()),
        periods=[dict(name=name, coverage={}) for name in backfill.PERIOD_NAMES])
    write_json(directory / 'plan.json', plan)
    sha = hashlib.sha256((directory / 'plan.json').read_bytes()).hexdigest()
    write_json(root / 'preflight.json', dict(
        status='HIKYUU_DIRECT_TDX_BACKFILL_PREFLIGHT_VERIFIED_NO_WRITES',
        production_writes=False, source_policy=backfill.SOURCE_POLICY,
        plan_directory=str(directory.resolve()), plan_sha256=sha))
    write_json(root / 'switch.json', dict(
        status='HIKYUU_DIRECT_TDX_PERIODS_PUBLISHED_AND_EXACTLY_VERIFIED',
        production_writes=True, source_policy=backfill.SOURCE_POLICY,
        local_kline_aggregation_allowed=False, target_start='2024-03-07',
        captured_through='2026-10-16',
        periods_processed=list(backfill.PERIOD_NAMES),
        periods={name: {} for name in backfill.PERIOD_NAMES},
        client_sample_rows=42, plan_sha256=sha))
    return directory


class LongPeriodProgressTests(unittest.TestCase):
    def run_prepare(self, root, through='2026-10-19', released=None,
                    period_history=None, prior_native=None, conflict=None,
                    empty_groups=()):
        released = RELEASED if released is None else released
        api = October19API()
        api.bars[9] = bars_for(released + [through])
        for name, history in (period_history or {}).items():
            period = next(item for item in enabled_periods(load_registry())
                          if item['name'] == name)
            api.bars[period['tdx_category']] = bars_for(history)
        package = root / 'venv/lib/python3.12/site-packages/hikyuu/data'
        package.mkdir(parents=True, exist_ok=True)
        module = b'pinned official module fixture'
        (package / 'pytdx_to_clickhouse.py').write_bytes(module)
        calls = []
        comparisons = []

        def capture(kind, _api, period, dates, keys, output, **kwargs):
            calls.append((period['name'], kind, dates))
            files = []
            for day in dates:
                path = output / (period['name'] + '-' + kind + '-' + day + '.bin')
                rows = 0 if (period['name'], kind) in empty_groups else 1
                payload = b'unchanged native source payload' if rows else b''
                path.write_bytes(payload)
                files.append(dict(day=day, file=path.name, rows=rows,
                                  rows_by_market={'BJ': 0, 'SH': rows, 'SZ': 0},
                                  bytes=len(payload),
                                  sha256=hashlib.sha256(payload).hexdigest()))
            return dict(files=files, exception_rows=0, _exceptions=[], receipts=[dict(
                market='SH', code='600000' if kind == 'equity' else '000001',
                rows_by_day={item['day']: item['rows'] for item in files},
                active_days=[item['day'] for item in files if item['rows']])])

        def target(kind, _db, period, day, item):
            key = (period['name'], day, kind)
            comparisons.append(key)
            # The incident: certified WEEK 10/16 has four later-snapshot changes.
            state = ('CONFLICT' if key == ('WEEK', '2026-10-16', 'index')
                     or key == conflict else 'EXACT' if not item['rows'] else 'EMPTY')
            return dict(state=state)

        accepted = dict(dates=released, releases=prior_native or [])
        patches = dict(
            CONTROL=root / 'daily', PYTHON=str(root / 'venv/bin/python'),
            durable_json=write_json,  # Directory fsync is Linux-only.
            MODULE_SHA256=hashlib.sha256(module).hexdigest(),
            auth_and_db=mock.Mock(return_value=({}, mock.Mock(
                rows=mock.Mock(return_value=[{'timezone': 'Asia/Shanghai'}])))),
            schema_snapshot=mock.Mock(return_value={'sha256': 'fixture'}),
            market_watermark=mock.Mock(return_value=(
                {market: int(released[-1].replace('-', ''))
                 for market in ('BJ', 'SH', 'SZ')},
                int(released[-1].replace('-', '')))),
            connect_tdx=mock.Mock(return_value=api),
            tdx_dates_ready=mock.Mock(return_value=True),
            equity_identities=mock.Mock(return_value=[('SH', '600000')]),
            index_identities=mock.Mock(return_value=[('SH', '000001')]),
            capture_equity_period=lambda *a, **kw: capture('equity', *a, **kw),
            capture_index_period=lambda *a, **kw: capture('index', *a, **kw),
            equity_target_state=lambda *a: target('equity', *a),
            index_target_state=lambda *a: target('index', *a),
            metadata_checks=mock.Mock(return_value={'ready': True}))
        with ExitStack() as stack:
            stack.enter_context(mock.patch.object(backfill, 'CONTROL', root / 'native'))
            stack.enter_context(mock.patch(
                'audit_hikyuu_daily_release.accepted_daily_release',
                return_value=accepted))
            stack.enter_context(mock.patch.multiple(planner, **patches))
            report = planner.prepare(through, emit=False)
        plan = json.loads((Path(report['report_directory']) / 'plan.json').read_text())
        self.assertTrue(api.disconnected)
        return report, plan, calls, comparisons

    def run_publish(self, root, prepared):
        sent = set()
        periods = enabled_periods(load_registry())
        by_table = {item['target_table']: item['name'] for item in periods}

        def target(kind, db, period, day, item):
            return dict(state='EXACT' if not item['rows'] or
                        (period['name'], day, kind) in sent else 'EMPTY')

        def send(db, table, path, query_id):
            name, kind, day = path.stem.split('-', 2)
            self.assertEqual(name, by_table[table])
            self.assertEqual(path.read_bytes(), b'unchanged native source payload')
            self.assertNotIn((name, day, kind), sent)
            sent.add((name, day, kind))

        with mock.patch.dict('sys.modules', fcntl=SimpleNamespace(
                flock=lambda *args: None, LOCK_EX=1, LOCK_NB=2)), \
                mock.patch.multiple(
                    publisher, CONTROL=root / 'daily', durable_json=write_json,
                    auth_and_db=mock.Mock(return_value=({}, mock.Mock(
                        rows=mock.Mock(return_value=[{'timezone': 'Asia/Shanghai'}])))),
                    current_schema_hash=mock.Mock(return_value='fixture'),
                    pending_mutations=mock.Mock(),
                    equity_target_state=lambda *a: target('equity', *a),
                    index_target_state=lambda *a: target('index', *a),
                    send_rowbinary=send, client_verify=mock.Mock(return_value=60),
                    advance_market_last_date=mock.Mock(return_value={
                        'after': {market: 20261023 for market in ('BJ', 'SH', 'SZ')}})):
            result = publisher.publish(prepared['report_directory'], emit=False)
        plan, receipt = load_plan(prepared['report_directory'])
        validated, steps = validate_daily_publish(plan, receipt, result['report_directory'])
        self.assertEqual(validated['status'], 'HIKYUU_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED')
        self.assertEqual(len(steps), 14)
        self.assertEqual(validated['inserted_steps'], 13)
        self.assertEqual(validated['reused_steps'], 1)
        return dict(plan=plan, plan_receipt=receipt, publish_report=validated,
                    step_receipts=steps)

    def test_october_19_plan_skips_certified_week_and_keeps_six_new_daily_periods(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            baseline_receipts(root / 'native')
            report, plan, calls, compared = self.run_prepare(root)
        self.assertEqual(report['status'], 'HIKYUU_DAILY_PLAN_READY_NO_WRITES')
        self.assertFalse(report['production_writes'])
        self.assertEqual(plan['conflicts'], [])
        self.assertEqual(plan['pending_steps'], 12)
        self.assertNotIn(('WEEK', '2026-10-16', 'index'), compared)
        self.assertEqual({name for name, _, _ in calls},
                         {'DAY', '1MIN', '5MIN', '15MIN', '30MIN', '60MIN'})

    def test_late_closed_bars_are_not_filtered_by_the_day_watermark(self):
        for name, through, closed in (
                ('WEEK', '2026-10-26', '2026-10-22'),
                ('MONTH', '2026-11-02', '2026-10-30'),
                ('QUARTER', '2027-01-04', '2026-12-31'),
                ('YEAR', '2027-01-04', '2026-12-31')):
            with self.subTest(period=name), tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
                root = Path(directory)
                baseline_receipts(root / 'native')
                report, plan, calls, _ = self.run_prepare(
                    root, through, released=RELEASED + [closed],
                    period_history={name: [closed, through]})
                self.assertEqual(report['status'], 'HIKYUU_DAILY_PLAN_READY_NO_WRITES')
                self.assertIn((name, 'equity', [closed]), calls)
                self.assertIn((name, 'index', [closed]), calls)

    def test_conflict_for_a_new_closed_week_still_blocks_publish(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            baseline_receipts(root / 'native')
            report, plan, _, _ = self.run_prepare(
                root, through='2026-10-23',
                period_history={'WEEK': ['2026-10-16', '2026-10-23']},
                conflict=('WEEK', '2026-10-23', 'index'))
        self.assertEqual(report['status'], 'HIKYUU_DAILY_PLAN_REVIEW_REQUIRED_NO_WRITES')
        self.assertEqual(plan['conflicts'], ['WEEK:2026-10-23:index'])

    def test_verified_release_skips_its_week_next_day_including_empty_equity_batch(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            baseline_receipts(root / 'native')
            report, plan, _, _ = self.run_prepare(
                root, through='2026-10-23',
                period_history={'WEEK': ['2026-10-16', '2026-10-23']},
                empty_groups={('WEEK', 'equity')})
            self.assertEqual(plan['reused_steps'], 1)
            week = next(item for item in plan['periods'] if item['name'] == 'WEEK')
            self.assertEqual(len(week['equity']['files']), 1)
            published = self.run_publish(root, report)
            report, plan, calls, _ = self.run_prepare(
                root, through='2026-10-26', released=RELEASED + ['2026-10-23'],
                period_history={'WEEK': ['2026-10-16', '2026-10-23', '2026-10-26']},
                prior_native=[published])
            self.assertEqual(report['status'], 'HIKYUU_DAILY_PLAN_READY_NO_WRITES')
            self.assertNotIn('WEEK', {name for name, _, _ in calls})
            self.assertEqual(plan['accepted_long_periods']['daily_dates']['WEEK'],
                             ['2026-10-23'])

    def test_unpublished_or_one_class_only_date_does_not_establish_coverage(self):
        for files in ([], [dict(day='2026-10-23', rows=1)]):
            with self.subTest(files=files), tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
                root = Path(directory)
                baseline_receipts(root / 'native')
                prior = dict(plan=dict(periods=[dict(
                    name='WEEK', source_dates=['2026-10-23'],
                    equity={'files': files}, index={'files': []})]))
                report, plan, calls, _ = self.run_prepare(
                    root, through='2026-10-26', released=RELEASED + ['2026-10-23'],
                    period_history={'WEEK': ['2026-10-16', '2026-10-23', '2026-10-26']},
                    prior_native=[prior])
                self.assertEqual(report['status'], 'HIKYUU_DAILY_PLAN_READY_NO_WRITES')
                self.assertIn(('WEEK', 'index', ['2026-10-23']), calls)

    def test_missing_or_changed_backfill_proof_stops_without_capturing(self):
        for change in ('missing', 'hash', 'switch'):
            with self.subTest(change=change), tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
                root = Path(directory)
                native = baseline_receipts(root / 'native')
                if change == 'missing':
                    (root / 'native/switch.json').unlink()
                elif change == 'hash':
                    (native / 'plan.json').write_text('{}')
                else:
                    path = root / 'native/switch.json'
                    value = json.loads(path.read_text())
                    value['plan_sha256'] = '0' * 64
                    write_json(path, value)
                with self.assertRaises((ValueError, OSError)):
                    self.run_prepare(root)


if __name__ == '__main__':
    unittest.main()
