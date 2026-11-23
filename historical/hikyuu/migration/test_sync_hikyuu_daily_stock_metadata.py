import copy
from contextlib import nullcontext
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import sync_hikyuu_daily_stock_metadata as task
REAL_LOAD_APPROVALS = task.load_approvals


APPROVED = dict(market='BJ', code='920196', name='南方乳业', type=11,
                valid=1, startDate=20261016, endDate=99999999)
OFFICIAL_NAMES = {('BJ', '920196'): ('南方乳业', 'N南乳')}


class FakeDB:
    def __init__(self, exact=False, fail=False):
        self.rows_by_key = {('BJ', '920196'): copy.deepcopy(APPROVED)} if exact else {}
        self.sends = 0
        self.fail = fail

    def rows(self, sql):
        if 'FROM system.columns' in sql:
            return [dict(name=name, type=kind, position=index)
                    for index, (name, kind) in enumerate(task.EXPECTED_COLUMNS, 1)]
        if 'FROM system.tables' in sql:
            return [dict(database='hku_base', name='stock', uuid='u',
                         engine='MergeTree', create_table_query='ddl')]
        if 'timezone()' in sql:
            return [dict(timezone='Asia/Shanghai')]
        if 'FROM system.mutations' in sql:
            return []
        if 'uniqExact(tuple(market,code))' in sql:
            return [dict(rows=len(self.rows_by_key), unique_keys=len(self.rows_by_key))]
        if 'FROM hku_base.stock WHERE (market,code)' in sql:
            return [copy.deepcopy(self.rows_by_key[key]) for key in sorted(self.rows_by_key)]
        if 'FROM hku_base.coderuletype' in sql:
            return [dict(market='BJ', codepre='920', type=11)]
        raise AssertionError(sql)

    def request(self, sql, *, write=False, query_id=None):
        self.sends += 1
        if self.fail:
            raise TimeoutError('uncertain')
        for line in sql.split('\n')[1:]:
            if line.strip():
                row = json.loads(line)
                self.rows_by_key[(row['market'],row['code'])] = row


class FakeAPI:
    def disconnect(self):
        pass


def observation(state='MISSING'):
    return dict(
        schema=dict(columns=[dict(name=name, type=kind, position=index)
                             for index, (name, kind) in enumerate(task.EXPECTED_COLUMNS, 1)],
                    table=dict(database='hku_base', name='stock', uuid='u',
                               engine='MergeTree', create_table_query='ddl')),
        target=[dict(market='BJ', code='920196', state=state,
                     current=None if state == 'MISSING' else copy.deepcopy(APPROVED))],
        prefix_rules=[dict(market='BJ', code='920196', prefix_length=3, type=11)],
        official=dict(approved=[dict(
            market='BJ', code='920196', name='南方乳业',
            source_name='南方乳业', status='HIKYUU_DIRECTORY_MATCH')], held_source_rows=0,
            importer_sha256='a' * 64, common_sha256='b' * 64),
        tdx={'DAY': [dict(market='BJ', code='920196', rows=1)]},
        accepted_dates=['2026-10-16'])


class DailyStockMetadataTests(unittest.TestCase):
    def setUp(self):
        registry, rows = REAL_LOAD_APPROVALS()
        registry['entries'] = [r for r in registry['entries'] if r['code'] == '920196']
        self.registry_patch = mock.patch.object(task, 'load_approvals', return_value=(registry, [APPROVED]))
        self.registry_patch.start()
        self.addCleanup(self.registry_patch.stop)

    def durable(self, path, value):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2),
                              encoding='utf-8')

    def test_registry_pins_reviewed_bj_listing(self):
        registry, rows = REAL_LOAD_APPROVALS()
        self.assertEqual(registry['schema_version'], 2)
        self.assertEqual(registry['reviewed_at'], '2026-10-21')
        self.assertEqual(rows, [APPROVED, dict(market='BJ', code='920296', name='文峰光电',
                         type=11, valid=1, startDate=20261021, endDate=99999999)])
        self.assertEqual(task.official_names(registry),
                         OFFICIAL_NAMES | {('BJ','920296'): ('文峰光电','N文峰')})
        self.assertEqual(len(registry['entries'][0]['evidence']), 3)

    def test_stock_state_distinguishes_missing_exact_and_conflict(self):
        self.assertEqual(task.stock_state(FakeDB(), [APPROVED])[0]['state'], 'MISSING')
        self.assertEqual(task.stock_state(FakeDB(exact=True), [APPROVED])[0]['state'], 'EXACT')
        db = FakeDB(exact=True)
        db.rows_by_key[('BJ', '920196')]['name'] = '错误名称'
        with self.assertRaisesRegex(ValueError, 'conflicts'):
            task.stock_state(db, [APPROVED])

    def test_each_approval_requires_its_own_listing_day_bars(self):
        _, approvals = REAL_LOAD_APPROVALS()
        def capture(api, period, dates, keys, output):
            self.assertEqual(len(dates), 1)
            expected_code = {'2026-10-16':'920196','2026-10-21':'920296'}[dates[0]]
            self.assertEqual(keys, [('BJ',expected_code,11)])
            return {'receipts':[dict(market='BJ',code=expected_code,rows=1)]}
        with mock.patch.object(task, 'connect_tdx', return_value=FakeAPI()), \
                mock.patch.object(task, 'capture_equity_period', side_effect=capture) as fetch:
            result, dates = task.tdx_coverage(approvals, Path.cwd())
        self.assertEqual(fetch.call_count, 6)
        self.assertEqual(dates, ['2026-10-16','2026-10-21'])
        self.assertTrue(all(len(items)==2 for items in result.values()))

    def test_two_approvals_publish_only_new_identity_and_preserve_old(self):
        registry, approvals = REAL_LOAD_APPROVALS()
        new = approvals[1]
        observed = observation('EXACT')
        observed['target'].append(dict(market='BJ',code='920296',state='MISSING',current=None))
        observed['official']['approved'].append(dict(market='BJ',code='920296',name='文峰光电',source_name='N文峰'))
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, \
                mock.patch.object(task, 'CONTROL', Path(directory)/'control'), \
                mock.patch.object(task, 'load_approvals', return_value=(registry,approvals)), \
                mock.patch.object(task, 'inspect', return_value=observed), \
                mock.patch.object(task, 'durable_json', side_effect=self.durable), \
                mock.patch.object(task, 'writer_lock', return_value=nullcontext()):
            db = FakeDB(exact=True)
            task.preflight(db=db,output=Path(directory)/'plan',emit=False)
            report = task.publish(Path(directory)/'plan',db=db,output=Path(directory)/'publish',emit=False)
            self.assertEqual(report['inserted_rows'],1)
            self.assertEqual(report['reused_rows'],1)
            self.assertEqual(db.rows_by_key,{('BJ','920196'):APPROVED,('BJ','920296'):new})

    def test_tdx_coverage_requires_all_three_periods_from_listing_day(self):
        counts = {'DAY': 1, '1MIN': 240, '5MIN': 48}
        capture = lambda _api, period, _dates, _keys, _output: {
            'receipts': [dict(market='BJ', code='920196',
                              rows=counts[period['name']])]}
        with mock.patch.object(task, 'connect_tdx', return_value=FakeAPI()), \
                mock.patch.object(task, 'capture_equity_period', side_effect=capture):
            result, dates = task.tdx_coverage([APPROVED], Path.cwd())
        self.assertEqual({name: rows[0]['rows'] for name, rows in result.items()},
                         counts)
        self.assertEqual(dates, ['2026-10-16'])

    def test_listing_coverage_rejects_missing_configured_period(self):
        api = FakeAPI()
        periods = [{'name': 'DAY'}, {'name': '1MIN'}]
        receipt = {'receipts': [dict(market='BJ', code='920196', rows=1)]}
        with mock.patch.object(task, 'connect_tdx', return_value=api), \
                mock.patch.object(task, 'enabled_periods', return_value=periods), \
                mock.patch.object(task, 'capture_equity_period', return_value=receipt):
            with self.assertRaisesRegex(ValueError, 'requires DAY, 1MIN and 5MIN'):
                task.tdx_coverage([APPROVED], Path.cwd())

    def test_official_name_can_lag_but_cannot_conflict(self):
        exact = task.reconcile_official_names(
            [APPROVED], {('BJ', '920196'): '南方乳业'}, OFFICIAL_NAMES)
        self.assertEqual(exact[0]['status'], 'HIKYUU_DIRECTORY_MATCH')
        alias = task.reconcile_official_names(
            [APPROVED], {('BJ', '920196'): 'N南乳'}, OFFICIAL_NAMES)
        self.assertEqual(alias[0]['status'], 'HIKYUU_DIRECTORY_REVIEWED_ALIAS')
        self.assertEqual(alias[0]['source_name'], 'N南乳')
        fallback = task.reconcile_official_names([APPROVED], {}, OFFICIAL_NAMES)
        self.assertEqual(fallback[0]['status'], 'REVIEWED_LISTING_EVIDENCE_FALLBACK')
        with self.assertRaisesRegex(ValueError, "observed='错误名称'"):
            task.reconcile_official_names(
                [APPROVED], {('BJ', '920196'): '错误名称'}, OFFICIAL_NAMES)

    def test_preflight_is_read_only_and_pins_plan(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, mock.patch.object(
                task, 'inspect', return_value=observation()), mock.patch.object(
                    task, 'durable_json', side_effect=self.durable):
            db = FakeDB()
            report = task.preflight(db=db, output=directory, emit=False)
            self.assertEqual(report['status'],
                             'HIKYUU_DAILY_STOCK_METADATA_PREFLIGHT_VERIFIED_NO_WRITES')
            self.assertFalse(report['production_writes'])
            self.assertEqual(report['target_states'], {'BJ920196': 'MISSING'})
            self.assertEqual(report['official_source_names'],
                             {'BJ920196': '南方乳业'})
            self.assertEqual(db.sends, 0)
            self.assertTrue((Path(directory) / 'plan.json').is_file())

    def test_publish_writes_once_and_exact_retry_reuses(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, mock.patch.object(
                task, 'CONTROL', Path(directory) / 'control'), mock.patch.object(
                    task, 'durable_json', side_effect=self.durable), mock.patch.object(
                        task, 'writer_lock', return_value=nullcontext()):
            plan_dir = Path(directory) / 'plan'
            publish_dir = Path(directory) / 'publish'
            db = FakeDB()
            with mock.patch.object(task, 'inspect', return_value=observation()):
                task.preflight(db=db, output=plan_dir, emit=False)
                report = task.publish(plan_dir, db=db, output=publish_dir, emit=False)
            self.assertEqual(
                report['status'],
                'HIKYUU_DAILY_STOCK_METADATA_PUBLISHED_AND_EXACTLY_VERIFIED')
            self.assertEqual(report['inserted_rows'], 1)
            self.assertEqual(db.sends, 1)

            exact_plan = Path(directory) / 'exact-plan'
            exact_publish = Path(directory) / 'exact-publish'
            with mock.patch.object(task, 'inspect', return_value=observation('EXACT')):
                task.preflight(db=db, output=exact_plan, emit=False)
                reused = task.publish(
                    exact_plan, db=db, output=exact_publish, emit=False)
            self.assertEqual(
                reused['status'],
                'HIKYUU_DAILY_STOCK_METADATA_ALREADY_EXACT_NO_WRITES')
            self.assertEqual(db.sends, 1)

    def test_uncertain_publish_sets_do_not_rerun_marker(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, mock.patch.object(
                task, 'CONTROL', Path(directory) / 'control'), mock.patch.object(
                    task, 'durable_json', side_effect=self.durable), mock.patch.object(
                        task, 'writer_lock', return_value=nullcontext()), mock.patch.object(
                            task, 'inspect', return_value=observation()):
            plan_dir = Path(directory) / 'plan'
            publish_dir = Path(directory) / 'publish'
            db = FakeDB(fail=True)
            task.preflight(db=db, output=plan_dir, emit=False)
            with self.assertRaises(TimeoutError):
                task.publish(plan_dir, db=db, output=publish_dir, emit=False)
            report = json.loads((publish_dir / 'report.json').read_text(encoding='utf-8'))
            self.assertEqual(report['production_writes'], 'POSSIBLE')
            self.assertTrue(report['do_not_rerun'])
            self.assertEqual(db.sends, 1)

    def test_load_plan_rejects_changed_plan(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, mock.patch.object(
                task, 'inspect', return_value=observation()), mock.patch.object(
                    task, 'durable_json', side_effect=self.durable):
            report = task.preflight(db=FakeDB(), output=directory, emit=False)
            plan = Path(directory) / 'plan.json'
            value = json.loads(plan.read_text(encoding='utf-8'))
            value['approvals'][0]['name'] = '篡改'
            plan.write_text(json.dumps(value, ensure_ascii=False), encoding='utf-8')
            with self.assertRaisesRegex(ValueError, 'receipt mismatch'):
                task.load_plan(directory)
            self.assertEqual(len(report['plan_sha256']), 64)


if __name__ == '__main__':
    unittest.main()
