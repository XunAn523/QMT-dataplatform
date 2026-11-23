"""Offline fixtures only; these tests do not certify server market data."""
import io
import json
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import unittest
import types
from contextlib import ExitStack, redirect_stdout
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import probe_hikyuu_trans_day_reconstruction as probe


def trade(clock, price, volume, side=0):
    return dict(time=clock, price=price, vol=volume, buyorsell=side)


def baseline():
    return dict(market='SH', code='600000', date=probe.epoch(probe.DAYS[0]),
                open=10000, high=11000, low=10000, close=11000, volume=200000, amount=210000)


class FakeAPI:
    def __init__(self, values):
        self.values = iter(values)
        self.calls = []

    def get_history_transaction_data(self, *args):
        self.calls.append(args)
        value = next(self.values)
        if isinstance(value, Exception):
            raise value
        return value

    def disconnect(self):
        pass


class ComparisonTests(unittest.TestCase):
    def test_zero_outlier_is_diagnostic_not_automatically_removed(self):
        rows = [trade('09:20', 20, 0, 8), trade('09:25', 10, 100), trade('15:00', 11, 100)]
        result = probe.compare(rows, baseline())
        self.assertFalse(result['variants']['ALL_RECORDS']['ohlc_equal'])
        regular = result['variants']['POSITIVE_VOLUME_SESSION']
        self.assertTrue(regular['ohlc_equal'])
        self.assertTrue(regular['volume_equal_under_same_raw_unit_hypothesis'])
        self.assertEqual(regular['status'], 'DIAGNOSTIC_ONLY')
        self.assertEqual(result['zero_volume_rows'], 1)
        self.assertEqual(len(rows), 3)

    def test_auction_and_postmarket_scopes_are_fixed(self):
        rows = [trade('09:25', 10, 100), trade('15:00', 11, 100), trade('15:05', 12, 7, 5)]
        result = probe.compare(rows, baseline())['variants']
        self.assertFalse(result['POSITIVE_VOLUME']['ohlc_equal'])
        self.assertTrue(result['POSITIVE_VOLUME_SESSION']['ohlc_equal'])
        self.assertEqual(result['POSITIVE_VOLUME_SESSION']['excluded_raw_volume'], '7')

    def test_minute_ties_and_identical_records_preserved(self):
        rows = [trade('09:30', 10, 100), trade('09:30', 10, 100), trade('09:30', 11, 100)]
        result = probe.compare(rows, baseline())
        self.assertEqual(result['duplicate_record_excess'], 1)
        self.assertEqual(result['variants']['ALL_RECORDS']['values']['volume'], '300')
        self.assertEqual(result['variants']['ALL_RECORDS']['values']['close'], '11')

    def test_unknown_positive_direction_not_certified(self):
        result = probe.compare([trade('09:25', 10, 100, 8)], baseline())
        self.assertEqual(result['variants']['POSITIVE_VOLUME_SESSION']['positive_unknown_direction_rows'], 1)
        self.assertEqual(result['status'], 'COMPARED_NOT_CERTIFIED')

    def test_no_one_tick_tolerance(self):
        ref = baseline()
        ref['close'] = 10999
        result = probe.compare([trade('09:25', 10, 100), trade('15:00', 11, 100)], ref)
        self.assertEqual(result['variants']['ALL_RECORDS']['difference']['close'], '0.001')
        self.assertFalse(result['variants']['ALL_RECORDS']['ohlc_equal'])

    def test_invalid_values_and_order_rejected(self):
        for rows in ([trade('15:00', 10, -1)], [trade('15:00', 10, 2**32-4)],
                     [trade('15:00', float('nan'), 1)], [trade('25:00', 10, 1)],
                     [trade('15:00', 11, 100), trade('09:25', 10, 100)]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                probe.compare(rows, baseline())

    def test_empty_not_no_trades(self):
        self.assertEqual(probe.compare([], baseline())['status'], 'EMPTY_UNRESOLVED')

    def test_amount_is_only_proxy(self):
        result = probe.compare([trade('09:25', 10, 100), trade('15:00', 11, 100)], baseline())
        value = result['variants']['ALL_RECORDS']
        self.assertEqual(value['amount_proxy_minus_db'], '0')
        self.assertNotIn('amount_equal', value)


class CollectionTests(unittest.TestCase):
    def reader(self, values):
        self.api = FakeAPI(values)
        return probe.Transactions(lambda: self.api, io.StringIO(), pause=lambda _: None)

    def test_short_page_continues_and_pages_are_prepended(self):
        older = [trade('09:30', 10, 1), trade('09:30', 10.01, 2)]
        newer = [trade('15:00', 11, 3)]
        reader = self.reader([newer, older, [], [], [], []])
        self.assertEqual(reader.day('SH600000', probe.DAYS[0]), older + newer)
        self.assertEqual([c[2] for c in self.api.calls], [0, 2000, 4000, 4000, 4000, 4000])

    def test_transient_empty_retried(self):
        expected = [trade('09:30', 10, 1)]
        reader = self.reader([[], [], expected])
        self.assertEqual(reader.page(1, '600000', 0, 20261012), expected)

    def test_exception_not_converted_to_confirmed_empty(self):
        reader = self.reader([ConnectionError(), [], [], []])
        with self.assertRaisesRegex(RuntimeError, 'not confirmed'):
            reader.page(1, '600000', 0, 20261012)

    def test_repeated_pages_fail(self):
        rows = [trade('09:30', 10, 1)]
        with self.assertRaisesRegex(ValueError, 'Repeated page'):
            self.reader([rows, rows]).day('SH600000', probe.DAYS[0])

    def test_pagination_cap_not_success(self):
        pages = [[trade('09:30', 10, i+1)] for i in range(22)]
        with self.assertRaisesRegex(ValueError, 'cap exceeded'):
            self.reader(pages).day('SH600000', probe.DAYS[0])


class BaselineTests(unittest.TestCase):
    def all_rows(self):
        return [dict(baseline(), market=s[:2], code=s[2:], date=probe.epoch(d))
                for s in probe.SYMBOLS for d in probe.DAYS]

    def test_missing_or_duplicate_reference_rejected(self):
        rows = self.all_rows()
        self.assertEqual(len(probe.normalize_db(rows)), 20)
        for wrong in (rows[:-1], rows + [rows[0]]):
            with self.assertRaises(ValueError):
                probe.normalize_db(wrong)

    def test_archive_hash_and_selected_rows(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            control = root/'artifacts/historical/hikyuu/migration_20240307/daily_incremental/tdx-equity-repair-20261017'
            folder = control/'fixture'
            folder.mkdir(parents=True)
            files = []
            for day in probe.DAYS:
                rows = [r for r in self.all_rows() if r['date'] == probe.epoch(day)]
                raw = b''.join(probe.ROW.pack(r['market'].encode(), r['code'].encode(),
                    *(r[k] for k in probe.FIELDS[2:])) for r in rows)
                path = folder/(day+'.rowbinary')
                path.write_bytes(raw)
                files.append(dict(day=day, file=path.name, rows=len(rows), bytes=len(raw), sha256=probe.sha(raw)))
            plan = dict(source_policy=probe.POLICY, accepted_dates=list(probe.DAYS),
                        periods=[dict(name='DAY', target_table='day_k', source_files=files)])
            raw = probe.encoded(plan)
            (folder/'plan.json').write_bytes(raw)
            probe.save(control/'switch.json', dict(plan_directory=str(folder), plan_sha256=probe.sha(raw),
                status='HIKYUU_DAILY_TDX_EQUITY_REPAIRED_AND_EXACTLY_VERIFIED', production_writes=True,
                source_policy=probe.POLICY, accepted_dates=list(probe.DAYS)))
            out = root/'output'
            out.mkdir()
            with patch.object(probe, 'PLAN_SHA', probe.sha(raw)):
                self.assertEqual(probe.archive_baseline(root, out), probe.normalize_db(self.all_rows()))
                (folder/files[0]['file']).write_bytes(b'corrupted')
                with self.assertRaisesRegex(ValueError, 'hash/size'):
                    probe.archive_baseline(root, out)

    def test_readonly_guard(self):
        db = probe.ReadOnlyDB(dict(url='http://127.0.0.1:8123', usr='x', pwd='x'))
        for sql in ('INSERT INTO x VALUES (1)', 'SELECT 1; SELECT 2'):
            with self.assertRaises(ValueError):
                db.rows(sql)

    def test_http_readonly_and_bounded(self):
        response = unittest.mock.MagicMock()
        response.__enter__.return_value.read.return_value = b'{"x":1}\n'
        opener = unittest.mock.Mock()
        opener.open.return_value = response
        with patch.object(probe.urllib.request, 'build_opener', return_value=opener):
            db = probe.ReadOnlyDB(dict(url='http://127.0.0.1:8123', usr='x', pwd='secret'))
            self.assertEqual(db.rows('SELECT 1 AS x'), [{'x': 1}])
        request = opener.open.call_args.args[0]
        self.assertIn('readonly=1', request.full_url)
        self.assertIn('max_execution_time=45', request.full_url)
        self.assertNotIn('secret', request.full_url)
        self.assertEqual(request.data, b'SELECT 1 AS x FORMAT JSONEachRow')

    def test_isolated_cli_help(self):
        result = subprocess.run([sys.executable, '-I', str(Path(probe.__file__).resolve()), '--help'],
                                cwd=Path(probe.__file__).anchor, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('--root', result.stdout)


class WorkflowTests(unittest.TestCase):
    def run_workflow(self, changed_source=False, changed_db=False):
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            root = Path(tmp)
            fixture = root/'module.py'
            fixture.write_text('# fake SDK for offline workflow test', encoding='utf-8')
            reference = probe.normalize_db(BaselineTests().all_rows())
            api = unittest.mock.Mock()
            captures = 0

            def fetch(market, code, offset, count, day):
                nonlocal captures
                if offset:
                    return []
                captures += 1
                price = 10.99 if changed_source and captures % 2 == 0 else 11
                return [trade('09:25', 10, 100), trade('15:00', price, 100)]

            api.get_history_transaction_data.side_effect = fetch
            api.connect.return_value = True
            package = types.ModuleType('pytdx')
            package.__file__ = str(fixture)
            hq = types.ModuleType('pytdx.hq')
            hq.TdxHq_API = lambda **kwargs: api
            auth = types.ModuleType('hikyuu_clickhouse_auth')
            auth.load_auth = lambda: {}
            stack.enter_context(patch.dict(sys.modules, {'pytdx': package, 'pytdx.hq': hq, 'hikyuu_clickhouse_auth': auth}))
            stack.enter_context(patch.object(probe.importlib.util, 'find_spec', return_value=types.SimpleNamespace(origin=str(fixture))))
            stack.enter_context(patch('importlib.metadata.packages_distributions', return_value={'pytdx': ['pytdx']}))
            stack.enter_context(patch('importlib.metadata.version', return_value='fixture'))
            stack.enter_context(patch.object(probe, 'archive_baseline', return_value=reference))
            db = unittest.mock.Mock()
            after = [dict(r) for r in reference]
            if changed_db:
                after[0]['close'] += 1
            db.baseline.side_effect = [reference, after]
            stack.enter_context(patch.object(probe, 'ReadOnlyDB', return_value=db))
            real_reader = probe.Transactions
            stack.enter_context(patch.object(probe, 'Transactions', side_effect=lambda factory, log:
                real_reader(factory, log, pause=lambda _: None)))
            stack.enter_context(patch.object(sys, 'argv', ['probe', '--root', str(root)]))
            with redirect_stdout(io.StringIO()):
                code = probe.main()
            directory = next((root/'artifacts/historical/hikyuu/trans_day_reconstruction_20261030').iterdir())
            report = json.loads((directory/'report.json').read_bytes())
            self.assertTrue((directory/'comparison.csv').exists())
            self.assertTrue((directory/'requests.jsonl.gz').exists())
            for name, digest in report['files'].items():
                self.assertEqual(probe.sha((directory/name).read_bytes()), digest)
            return code, report

    def test_complete_workflow_keeps_certification_false(self):
        code, report = self.run_workflow()
        self.assertEqual(code, 0)
        self.assertEqual(report['summary']['POSITIVE_VOLUME_SESSION']['ohlc_equal'], 20)
        self.assertFalse(report['certified_exact_source'])
        self.assertFalse(report['production_writes'])

    def test_changed_source_not_counted_as_verified_match(self):
        code, report = self.run_workflow(changed_source=True)
        self.assertEqual(code, 2)
        self.assertEqual(report['session_statuses'], {'SOURCE_CHANGED': 20})
        self.assertEqual(report['summary']['ALL_RECORDS']['eligible_sessions'], 0)

    def test_changed_database_stops(self):
        code, report = self.run_workflow(changed_db=True)
        self.assertEqual(code, 2)
        self.assertEqual(report['status'], 'STOPPED')
        self.assertIn('baseline changed', report['error'])


if __name__ == '__main__':
    unittest.main()
