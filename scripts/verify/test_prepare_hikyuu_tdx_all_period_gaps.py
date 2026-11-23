from contextlib import redirect_stdout
import datetime as dt
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import prepare_hikyuu_tdx_all_period_gaps as task


IDENTITY = dict(market='SZ', code='000001', kind='EQUITY', type=1)
THROUGH = dt.date(2026, 10, 23)


def bar(day, hour=0, minute=0, **changes):
    value = dict(year=int(day[:4]), month=int(day[5:7]), day=int(day[8:]),
                 hour=hour, minute=minute, open=10.0, high=11.0, low=9.0,
                 close=10.5, amount=100.0, vol=20.0)
    value.update(changes)
    return value


def save(path, value):
    Path(path).write_text(json.dumps(value), encoding='utf-8')


class AllPeriodGapTests(unittest.TestCase):
    def test_ten_period_orchestration_only_compares_and_pins_missing_candidates(self):
        db=Mock()
        payload=(1700000000,10,11,9,10,100,200)
        db.rows.return_value=[dict(payloads=[payload])]
        def capture(path,*args):
            path.mkdir(parents=True,exist_ok=True)
            save(path/'source.json',dict(rows=1))
            return dict(issues={})
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temp, \
                patch.object(task,'load_fund_release',return_value={'plan':{}}), \
                patch.object(task.inventory,'identity_scope',return_value=[IDENTITY]), \
                patch.object(task.inventory,'snapshot',return_value={'through':'2026-10-23'}), \
                patch.object(task,'schema_snapshot',return_value={'columns':[]}), \
                patch.object(task,'official_module_hash',return_value='official'), \
                patch.object(task,'capture',side_effect=capture), \
                patch.object(task,'source_values',return_value={payload[0]:payload}), \
                patch.object(task,'durable_json',side_effect=save), \
                patch.object(task,'close_apis'), redirect_stdout(io.StringIO()):
            report=task.run(db,Path(temp))
            self.assertEqual(report['status'],task.SUCCESS)
            self.assertEqual(set(report['periods']),set(task.NAMES))
            self.assertEqual(report['missing_rows'],0)
            self.assertEqual(len(task.read(Path(temp)/'details.json')),10)
            for call in db.rows.call_args_list:
                self.assertTrue(call.args[0].startswith('SELECT '))
            self.assertEqual(db.rows.call_count,10)

    def test_each_direct_native_period_captures_history_without_project_start(self):
        for period in task.enabled_periods(task.load_registry()):
            with self.subTest(period=period['name']), tempfile.TemporaryDirectory(dir=Path.cwd()) as temp:
                # All dates belong to closed periods, including YEAR.
                bars = [bar('2020-12-31', 9, 35), bar('2025-12-31', 15, 0)]
                api = Mock()
                api.get_security_bars.side_effect = [bars, [], [], bars]
                api.get_index_bars.return_value = [bar('2026-10-23')]
                result = task.capture_once(Path(temp), IDENTITY, period, THROUGH, api)
                self.assertEqual(result['rows'], 2)
                self.assertTrue(str(result['first']).startswith('20201231'))
                self.assertEqual(api.get_security_bars.call_args_list[0].args[0], period['tdx_category'])

    def test_short_page_is_followed_until_empty_and_uses_actual_offset(self):
        period = dict(name='1MIN', target_table='min_k', tdx_category=8)
        latest, older = [bar('2026-10-23',9,31)], [bar('2026-06-01',9,31)]
        api = Mock()
        api.get_security_bars.side_effect = [latest, older, [], [], latest]
        api.get_index_bars.return_value = [bar('2026-10-23')]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temp:
            result = task.capture_once(Path(temp), IDENTITY, period, THROUGH, api)
        self.assertEqual(result['rows'], 2)
        self.assertEqual([call.args[3] for call in api.get_security_bars.call_args_list], [0,1,2,2,0])

    def test_empty_target_requires_live_sentinel(self):
        api = Mock()
        api.get_security_bars.return_value = []
        api.get_index_bars.return_value = []
        with self.assertRaisesRegex(ConnectionError, 'sentinel'):
            task.page(api, IDENTITY, dict(name='DAY',tdx_category=9), 0)

    def test_shifted_capture_is_not_committed(self):
        api = Mock()
        api.get_security_bars.side_effect = [[bar('2026-10-22')], [], [], [bar('2026-10-23')]]
        api.get_index_bars.return_value = [bar('2026-10-23')]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temp:
            with self.assertRaisesRegex(ConnectionError, 'changed'):
                task.capture_once(Path(temp), IDENTITY, dict(name='DAY',tdx_category=9), THROUGH, api)
            self.assertFalse((Path(temp)/'source.json').exists())

    def test_open_long_periods_excluded_but_current_day_minutes_retained(self):
        for name, expected in (('MONTH',1),('QUARTER',1),('YEAR',0),('1MIN',2)):
            with self.subTest(name=name), tempfile.TemporaryDirectory(dir=Path.cwd()) as temp:
                bars = [bar('2026-09-30',15),bar('2026-10-23',15)]
                api = Mock()
                api.get_security_bars.side_effect = [bars, [], [], bars]
                api.get_index_bars.return_value = [bar('2026-10-23')]
                result = task.capture_once(Path(temp), IDENTITY, dict(name=name,tdx_category=9), THROUGH, api)
                self.assertEqual(result['rows'], expected)

    def test_qmt_and_tdx_existing_keys_and_duplicates_are_kept(self):
        for name in task.NAMES:
            with self.subTest(name=name), tempfile.TemporaryDirectory(dir=Path.cwd()) as temp:
                source = {1700000000:(1700000000,10,11,9,10,100,200),
                          1700000060:(1700000060,20,21,19,20,100,200)}
                # Existing QMT value conflicts, with original duplicate multiplicity.
                live = [(1700000000,12,13,11,12,100,200)]*2
                with patch.object(task, 'durable_json', side_effect=save):
                    result = task.compare(Path(temp), IDENTITY, dict(name=name), source, live)
                self.assertEqual(result['missing'],1)
                self.assertEqual(result['conflicting'],1)
                self.assertEqual(result['duplicate_live_rows'],1)
                self.assertEqual(live, [(1700000000,12,13,11,12,100,200)]*2)
                expected = task.encode_rowbinary(dict(zip(task.FIELDS,('SZ','000001',*source[1700000060]))),name)
                self.assertEqual((Path(temp)/'missing.rowbinary').read_bytes(),expected)

    def test_changed_committed_source_refuses_reuse(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temp:
            path = Path(temp)
            for name in ('raw.jsonl.gz','issues.jsonl.gz','source.rowbinary'):
                (path/name).write_bytes(b'original')
            save(path/'source.json',dict(plan_sha256='plan',files={name:task.proof(path/name)
                 for name in ('raw.jsonl.gz','issues.jsonl.gz','source.rowbinary')}))
            (path/'source.rowbinary').write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError,'artifact changed'), patch.object(task,'current_api') as api:
                task.capture(path,IDENTITY,dict(name='DAY'),THROUGH,'plan')
            api.assert_not_called()

    def test_dst_missing_key_is_reported_without_rewriting(self):
        epoch = int(dt.datetime(1991,6,3,tzinfo=task.ZoneInfo('Asia/Shanghai')).timestamp())
        payload=(epoch,10,11,9,10,100,200)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temp, patch.object(task,'durable_json',side_effect=save):
            result=task.compare(Path(temp),IDENTITY,dict(name='DAY'),{epoch:payload},[])
            self.assertEqual(result['timestamp_review_epochs'],[epoch])
            self.assertEqual((Path(temp)/'missing.rowbinary').read_bytes(),
                task.encode_rowbinary(dict(zip(task.FIELDS,('SZ','000001',*payload))),'DAY'))

    def test_provenance_only_reads_hikyuu_source_range(self):
        db=Mock()
        db.rows.return_value=[dict(payloads=[])]
        task.read_live(db,dict(name='1MIN',target_table='min_k'),IDENTITY,{10:(),20:()})
        sql=db.rows.call_args.args[0]
        self.assertTrue(sql.startswith('SELECT '))
        self.assertIn('FROM hku_data.min_k',sql)
        self.assertIn("code='000001'",sql)
        self.assertIn('toDateTime(10)',sql)
        self.assertNotIn('qmt_',sql)


if __name__=='__main__':
    unittest.main()
