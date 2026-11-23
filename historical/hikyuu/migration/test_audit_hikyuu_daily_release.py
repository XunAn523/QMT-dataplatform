"""Accepted Hikyuu daily release audit tests."""
import hashlib
import json
from pathlib import Path
import tempfile
from unittest.mock import patch
import unittest

from audit_hikyuu_daily_release import (
    accepted_expectations, aggregate_releases, apply_tdx_equity_repair,
    load_tdx_equity_repair, planned_steps, release_totals,
    validate_daily_publish)
from audit_cross_account_availability import (
    BASE_EXPECTED, privileged_accepted_snapshot)


class DailyReleaseAuditTests(unittest.TestCase):
    def plan(self, day='2026-10-16'):
        periods = []
        for name, stock_rows, index_rows in (
                ('DAY', 10, 2), ('1MIN', 20, 4), ('5MIN', 30, 6)):
            periods.append(dict(
                name=name,
                stock_days=[dict(
                    day=day, source_checks={'rows': stock_rows},
                    source_signature=[
                        {'market': 'BJ', 'rows': 1},
                        {'market': 'SH', 'rows': stock_rows - 2},
                        {'market': 'SZ', 'rows': 1}])],
                index=dict(exception_rows=1, files=[dict(
                    day=day, rows=index_rows,
                    rows_by_market={'BJ': 1, 'SH': index_rows - 2, 'SZ': 1})])))
        return dict(schema_version=1,
                    status='HIKYUU_DAILY_PLAN_READY_NO_WRITES',
                    metadata={'ready': True}, conflicts=[],
                    accepted_dates=[day], periods=periods)

    def write_publish(self, root, plan_sha, plan, bad_rows=False):
        receipts = []
        for period in plan['periods']:
            receipts.extend([
                dict(period=period['name'], day='2026-10-16', kind='equity',
                     result='INSERTED',
                     rows=period['stock_days'][0]['source_checks']['rows']),
                dict(period=period['name'], day='2026-10-16', kind='index',
                     result='INSERTED', rows=period['index']['files'][0]['rows']),
            ])
        if bad_rows:
            receipts[0]['rows'] += 1
        report = dict(
            status='HIKYUU_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED',
            production_writes=True,
            report_directory=str(root), plan_sha256=plan_sha,
            accepted_dates=['2026-10-16'], completed_steps=6,
            inserted_steps=6, reused_steps=0, client_sample_rows=9,
            periods={
                period['name']: {
                    'stock_rows': period['stock_days'][0]['source_checks']['rows'],
                    'index_rows': period['index']['files'][0]['rows']}
                for period in plan['periods']},
            market_last_date={'BJ': 20261016, 'SH': 20261016, 'SZ': 20261016})
        (root / 'report.json').write_text(json.dumps(report), encoding='utf-8')
        (root / 'step-receipts.json').write_text(
            json.dumps(receipts), encoding='utf-8')

    def test_release_totals_preserve_period_and_market_counts(self):
        totals = release_totals(self.plan())
        self.assertEqual(totals['DAY']['stock_rows'], 10)
        self.assertEqual(totals['1MIN']['index_rows'], 4)
        self.assertEqual(totals['5MIN']['stock_rows_by_market'],
                         {'BJ': 1, 'SH': 28, 'SZ': 1})
        self.assertEqual(totals['5MIN']['index_exceptions'], 1)

    def test_release_totals_accept_full_native_tdx_registry(self):
        names = ('DAY', '1MIN', '5MIN', 'WEEK', 'MONTH', 'QUARTER',
                 'YEAR', '15MIN', '30MIN', '60MIN')
        plan = {'schema_version': 2, 'periods': [
            {'name': name, 'equity': {'files': []},
             'index': {'files': [], 'exception_rows': 0}}
            for name in names]}
        totals = release_totals(plan)
        self.assertEqual(tuple(totals), names)
        self.assertTrue(all(item['stock_rows'] == 0
                            and item['index_rows'] == 0
                            for item in totals.values()))

    def test_publish_receipt_must_exactly_match_every_planned_step(self):
        plan = self.plan()
        receipt = {'plan_sha256': 'a' * 64}
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory).resolve()
            self.write_publish(root, receipt['plan_sha256'], plan)
            report, steps = validate_daily_publish(plan, receipt, root)
            self.assertEqual(report['completed_steps'], 6)
            self.assertEqual(len(steps), 6)
            self.write_publish(root, receipt['plan_sha256'], plan, bad_rows=True)
            with self.assertRaisesRegex(ValueError, 'differs'):
                validate_daily_publish(plan, receipt, root)

    def test_native_clock_variant_survives_publish_and_next_release_audit(self):
        plan = self.plan()
        plan['schema_version'] = 2
        plan['source_policy'] = 'HIKYUU_OFFICIAL_TDX_ALL_KLINES'
        for period in plan['periods']:
            stock = period['stock_days'][0]
            period['equity'] = {'files': [{
                'day': stock['day'], 'rows': stock['source_checks']['rows'],
                'rows_by_market': {row['market']: row['rows']
                                   for row in stock['source_signature']}}]}
        minute = plan['periods'][1]
        minute['equity']['session_clock_variants'] = [{
            'period': '1MIN', 'identity': 'SH600293', 'day': '2026-10-16',
            'missing_clocks': ['1130'], 'extra_clocks': ['1300']}]
        receipt = {'plan_sha256': 'a' * 64}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            self.write_publish(root, receipt['plan_sha256'], plan)
            path = root / 'report.json'
            report = json.loads(path.read_text())
            report['source_policy'] = plan['source_policy']
            report['periods']['1MIN']['equity_clock_variant_sessions'] = 1
            path.write_text(json.dumps(report))
            validate_daily_publish(plan, receipt, root)
            totals = release_totals(plan)
            self.assertEqual(totals['1MIN']['equity_clock_variant_sessions'], 1)
            releases = {'a' * 64: dict(plan=plan, plan_receipt=receipt, totals=totals)}
            combined = aggregate_releases(releases, publish_reports=1)
            self.assertEqual(combined['totals']['1MIN']['equity_clock_variant_sessions'], 1)
            report['periods']['1MIN']['equity_clock_variant_sessions'] = 2
            path.write_text(json.dumps(report))
            with self.assertRaisesRegex(ValueError, 'differs'):
                validate_daily_publish(plan, receipt, root)

    def test_duplicate_planned_step_is_rejected(self):
        plan = self.plan()
        plan['periods'][0]['stock_days'].append(
            dict(plan['periods'][0]['stock_days'][0]))
        with self.assertRaisesRegex(ValueError, 'duplicated'):
            planned_steps(plan)

    def test_all_five_clock_variants_survive_ten_period_publish_and_release_chain(self):
        plan = self.plan()
        plan.update(schema_version=2, source_policy='HIKYUU_OFFICIAL_TDX_ALL_KLINES')
        for period in plan['periods']:
            stock = period['stock_days'][0]
            period['equity'] = {'files': [{
                'day': stock['day'], 'rows': stock['source_checks']['rows'],
                'rows_by_market': {row['market']: row['rows']
                                   for row in stock['source_signature']}}]}
        receipt = {'plan_sha256': 'a' * 64}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            self.write_publish(root, receipt['plan_sha256'], plan)
            report_path = root / 'report.json'
            steps_path = root / 'step-receipts.json'
            report = json.loads(report_path.read_text())
            steps = json.loads(steps_path.read_text())
            for name, rows in (('WEEK', 0), ('MONTH', 0), ('QUARTER', 0),
                               ('YEAR', 0), ('15MIN', 16), ('30MIN', 8), ('60MIN', 4)):
                files = [{'day': '2026-10-16', 'rows': rows,
                          'rows_by_market': {'SH': rows}}] if rows else []
                plan['periods'].append(dict(
                    name=name, equity={'files': files},
                    index={'files': [], 'exception_rows': 0}))
                report['periods'][name] = {'stock_rows': rows, 'index_rows': 0}
                if rows:
                    steps.append(dict(period=name, day='2026-10-16', kind='equity',
                                      result='INSERTED', rows=rows))
            minute_periods = ('1MIN', '5MIN', '15MIN', '30MIN', '60MIN')
            for period in plan['periods']:
                name = period['name']
                if name in minute_periods:
                    period['equity']['session_clock_variants'] = [dict(
                        period=name, identity='SH600293', day='2026-10-16',
                        missing_clocks=['1130'], extra_clocks=['1300'])]
                    report['periods'][name]['equity_clock_variant_sessions'] = 1
            report.update(source_policy=plan['source_policy'],
                          completed_steps=len(steps), inserted_steps=len(steps))
            report_path.write_text(json.dumps(report))
            steps_path.write_text(json.dumps(steps))
            validate_daily_publish(plan, receipt, root)
            older = self.plan('2026-10-15')
            combined = aggregate_releases({
                'a' * 64: dict(plan=plan, plan_receipt=receipt, totals=release_totals(plan)),
                'b' * 64: dict(plan=older, plan_receipt={'plan_sha256': 'b' * 64},
                               totals=release_totals(older))}, publish_reports=2)
            for name in minute_periods:
                self.assertEqual(combined['totals'][name]['equity_clock_variant_sessions'], 1)
            report['periods']['60MIN']['equity_clock_variant_sessions'] = 0
            report_path.write_text(json.dumps(report))
            with self.assertRaisesRegex(ValueError, 'differs'):
                validate_daily_publish(plan, receipt, root)

    def test_distinct_daily_releases_are_aggregated_without_overlap(self):
        releases = {}
        for index, day in enumerate(('2026-10-16', '2026-10-17')):
            plan = self.plan(day)
            digest = str(index + 1) * 64
            releases[digest] = dict(
                plan=plan, plan_receipt={'plan_sha256': digest},
                totals=release_totals(plan))
        result = aggregate_releases(releases, publish_reports=2)
        self.assertEqual(result['dates'], ['2026-10-16', '2026-10-17'])
        self.assertEqual(result['verified_steps'], 12)
        self.assertEqual(result['totals']['DAY']['stock_rows'], 20)
        releases['2' * 64]['plan']['accepted_dates'] = ['2026-10-16']
        with self.assertRaisesRegex(ValueError, 'overlap'):
            aggregate_releases(releases, publish_reports=2)

    def test_repair_replaces_legacy_equity_totals_with_tdx_counts(self):
        plan = self.plan()
        accepted = dict(plan=plan, totals=release_totals(plan))
        release = aggregate_releases(
            {'a' * 64: dict(accepted, plan_receipt={'plan_sha256': 'a' * 64})},
            publish_reports=1)
        repaired_periods = []
        for name, rows in (('DAY', 9), ('1MIN', 18), ('5MIN', 27)):
            repaired_periods.append({
                'name': name, 'source_rows': rows,
                'source_rows_by_market': {'BJ': 1, 'SH': rows - 2, 'SZ': 1},
            })
        repair = {'plan': {'accepted_dates': ['2026-10-16'],
                           'periods': repaired_periods},
                  'receipt': {'live_schema_sha256': 'b' * 64}}
        result = apply_tdx_equity_repair(release, repair)
        self.assertEqual(result['totals']['1MIN']['stock_rows'], 18)
        self.assertEqual(result['totals']['5MIN']['stock_rows_by_market']['SH'], 25)
        self.assertIs(result['releases'][0]['equity_repair'], repair)

    def test_tdx_repair_receipt_pins_plan_and_all_inputs(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary).resolve()
            run = root / 'preflight_run'
            run.mkdir()
            periods = []
            receipt_periods = {}
            for name, table in (('DAY', 'day_k'), ('1MIN', 'min_k'),
                                ('5MIN', 'min5_k')):
                inputs = []
                for prefix in ('tdx', 'preserved'):
                    path = run / (prefix + '-' + name.lower() + '.rowbinary')
                    payload = (prefix + name).encode()
                    path.write_bytes(payload)
                    inputs.append({'file': path.name, 'bytes': len(payload),
                                   'sha256': hashlib.sha256(payload).hexdigest()})
                period = {
                    'name': name, 'target_table': table,
                    'shadow_table': table + '_tdx_repair_20261017',
                    'source_rows': 1,
                    'source_rows_by_market': {'BJ': 0, 'SH': 1, 'SZ': 0},
                    'desired_rows_by_market': {'BJ': 1, 'SH': 2, 'SZ': 3},
                    'source_files': [inputs[0]],
                    'preserved_files': [inputs[1]],
                }
                periods.append(period)
                receipt_periods[name] = {
                    key: period[key] for key in (
                        'target_table', 'source_rows', 'source_rows_by_market',
                        'desired_rows_by_market')}
                receipt_periods[name]['backup_table'] = (
                    'hku_data.' + period['shadow_table'])
            plan = {
                'source_policy': 'HIKYUU_OFFICIAL_TDX_ALL_KLINES',
                'accepted_dates': [
                    '2026-10-12', '2026-10-13', '2026-10-14',
                    '2026-10-15', '2026-10-16'],
                'periods': periods,
            }
            raw = json.dumps(plan).encode()
            (run / 'plan.json').write_bytes(raw)
            receipt = {
                'status': 'HIKYUU_DAILY_TDX_EQUITY_REPAIRED_AND_EXACTLY_VERIFIED',
                'production_writes': True,
                'source_policy': plan['source_policy'],
                'accepted_dates': plan['accepted_dates'],
                'plan_directory': str(run),
                'plan_sha256': hashlib.sha256(raw).hexdigest(),
                'live_schema_sha256': 'a' * 64,
                'live_uuids': {table: 'a' * 36 for table in
                               ('day_k', 'min_k', 'min5_k')},
                'backup_uuids': {table: 'b' * 36 for table in
                                 ('day_k', 'min_k', 'min5_k')},
                'client_sample_rows': 1,
                'periods': receipt_periods,
            }
            (root / 'switch.json').write_text(json.dumps(receipt), encoding='utf-8')
            with patch('audit_hikyuu_daily_release.TDX_REPAIR_ROOT', root):
                loaded = load_tdx_equity_repair(required=True)
                self.assertEqual(loaded['receipt']['plan_sha256'],
                                 receipt['plan_sha256'])
                (run / 'tdx-day.rowbinary').write_bytes(b'changed')
                with self.assertRaisesRegex(ValueError, 'input file changed'):
                    load_tdx_equity_repair(required=True)

    @patch('audit_hikyuu_daily_release.published_stock_additions')
    @patch('audit_hikyuu_daily_release.latest_reference_counts')
    @patch('audit_hikyuu_daily_release.accepted_daily_release')
    def test_accepted_expectations_combine_verified_release_counts(
            self, latest, references, additions):
        latest.return_value = {'totals': release_totals(self.plan())}
        references.return_value = {
            'hku_base.stkweight': {'BJ': 11, 'SH': 12, 'SZ': 13},
            'hku_base.stkfinance': {'BJ': 21, 'SH': 22, 'SZ': 23}}
        additions.return_value = {('BJ', '920196'): {'market': 'BJ'}}
        base = {
            'hku_base.stock': {'BJ': 1, 'SH': 2, 'SZ': 3},
            'hku_base.stkweight': {'BJ': 1, 'SH': 2, 'SZ': 3},
            'hku_base.stkfinance': {'BJ': 1, 'SH': 2, 'SZ': 3},
            'hku_data.day_k': {'BJ': 100, 'SH': 200, 'SZ': 300},
            'hku_data.min_k': {'BJ': 100, 'SH': 200, 'SZ': 300},
            'hku_data.min5_k': {'BJ': 100, 'SH': 200, 'SZ': 300}}
        expected, _ = accepted_expectations(base)
        self.assertEqual(expected['hku_base.stock']['BJ'], 2)
        self.assertEqual(expected['hku_base.stkweight']['SH'], 12)
        self.assertEqual(expected['hku_data.day_k'],
                         {'BJ': 102, 'SH': 208, 'SZ': 302})

    @patch('replace_index_klines_with_tdx.replacement_receipt')
    @patch('audit_hikyuu_daily_release.published_stock_additions')
    @patch('audit_hikyuu_daily_release.latest_reference_counts')
    @patch('audit_hikyuu_daily_release.accepted_daily_release')
    def test_index_replacement_supersedes_old_live_index_counts(
            self, latest, references, additions, replacement):
        latest.return_value = {'totals': release_totals(self.plan())}
        references.return_value = {
            'hku_base.stkweight': {'BJ': 1, 'SH': 1, 'SZ': 1},
            'hku_base.stkfinance': {'BJ': 1, 'SH': 1, 'SZ': 1}}
        additions.return_value = {('BJ', '920196'): {'market': 'BJ'}}
        replacement.return_value = {'receipt': {'periods': {
            name: {
                'source_rows_by_market': {'BJ': 5, 'SH': 6, 'SZ': 7},
                'old_index_rows_by_market': {'BJ': 2, 'SH': 3, 'SZ': 4},
            } for name in ('DAY', '1MIN', '5MIN')}}}
        base = {
            'hku_base.stock': {'BJ': 1, 'SH': 1, 'SZ': 1},
            'hku_base.stkweight': {'BJ': 1, 'SH': 1, 'SZ': 1},
            'hku_base.stkfinance': {'BJ': 1, 'SH': 1, 'SZ': 1},
            'hku_data.day_k': {'BJ': 100, 'SH': 200, 'SZ': 300},
            'hku_data.min_k': {'BJ': 100, 'SH': 200, 'SZ': 300},
            'hku_data.min5_k': {'BJ': 100, 'SH': 200, 'SZ': 300}}
        expected, _ = accepted_expectations(base)
        # Daily DAY adds (2, 8, 2); replacement then removes (2, 3, 4)
        # and inserts (5, 6, 7).
        self.assertEqual(expected['hku_data.day_k'],
                         {'BJ': 105, 'SH': 211, 'SZ': 305})

    @patch('audit_cross_account_availability.subprocess.check_output')
    def test_cross_account_reads_root_owned_receipts_through_sudo(self, command):
        snapshot = dict(
            expected={table: dict(markets)
                      for table, markets in BASE_EXPECTED.items()},
            accepted_through='2026-10-16')
        command.return_value = json.dumps(snapshot)
        self.assertEqual(privileged_accepted_snapshot(), snapshot)
        arguments = command.call_args.args[0]
        self.assertEqual(arguments[:2], ['sudo', '-n'])
        self.assertEqual(arguments[-1], '--accepted-snapshot')

    def test_fund_acceptance_adds_only_new_metadata_and_fund_payload_totals(self):
        base={'hku_base.stock':{'BJ':1,'SH':2,'SZ':3},'hku_data.day_k':{'BJ':10,'SH':20,'SZ':30}}
        fund=dict(plan={'metadata_candidates':[{'market':'SH'}]*2+[{'market':'SZ'}]*6},
                  periods={'DAY':{'target_table':'day_k','market_rowbinary':{
                      'BJ':{'rows':0},'SH':{'rows':100},'SZ':{'rows':50}}}})
        with patch('audit_hikyuu_daily_release.accepted_daily_release',return_value={'totals':{}}), \
                patch('audit_hikyuu_daily_release.latest_reference_counts',return_value={}), \
                patch('audit_hikyuu_daily_release.published_stock_additions',return_value={}), \
                patch('replace_index_klines_with_tdx.replacement_receipt',return_value=None), \
                patch('hikyuu_fund_release.load_fund_release',return_value=fund):
            expected,core=accepted_expectations(base)
        self.assertEqual(expected['hku_base.stock'],{'BJ':1,'SH':4,'SZ':9})
        self.assertEqual(expected['hku_data.day_k'],{'BJ':10,'SH':120,'SZ':80})
        self.assertEqual(core,{'totals':{}})
        self.assertEqual(base['hku_data.day_k']['SH'],20)


if __name__ == '__main__':
    unittest.main()
