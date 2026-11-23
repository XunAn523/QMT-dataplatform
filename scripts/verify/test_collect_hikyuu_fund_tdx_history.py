"""Exercise capture, interruption, source drift and immutable fund scope."""
from contextlib import contextmanager, redirect_stdout
import datetime as dt
import gzip
import io
import json
from pathlib import Path
import struct
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

import collect_hikyuu_fund_tdx_history as target


THROUGH = dt.date(2026, 10, 20)
FUND = dict(market='SH', code='510300')
PERIODS = {row['name']: row for row in target.enabled_periods(target.load_registry())}


def bar(day='2026-10-20', clock='15:00', **changes):
    day = dt.date.fromisoformat(day)
    hour, minute = map(int, clock.split(':'))
    return dict(year=day.year, month=day.month, day=day.day,
                hour=hour, minute=minute, open=3.125, high=3.126,
                low=3.124, close=3.125, amount=123456.875, vol=321.25, **changes)


class API:
    """Newest-page offsets with chronological rows, as on the real TDX endpoint."""
    def __init__(self, bars, *, page_cap=800, empty=None):
        self.bars = bars
        self.page_cap = page_cap
        self.empty = empty
        self.calls = []

    def get_security_bars(self, category, market, code, offset, count):
        self.calls.append((category, market, code, offset, count))
        end = len(self.bars) - offset
        return self.bars[max(0, end-min(count, self.page_cap)):end] if end > 0 else self.empty

    def get_index_bars(self, *_args):
        return [bar()]


def save(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, allow_nan=False), encoding='utf-8')


@contextmanager
def unlocked(_output):
    yield


class CaptureTests(unittest.TestCase):
    def capture(self, directory, period='1MIN', bars=None, api=None):
        return target.capture_once(Path(directory), PERIODS[period], FUND, THROUGH,
                                   api or API(bars or [bar()]))

    def test_ten_native_categories_use_security_endpoint_and_official_scaling(self):
        cases = {'DAY': '2026-10-20', 'WEEK': '2026-10-16', 'MONTH': '2026-09-30',
                 'QUARTER': '2026-09-30', 'YEAR': '2025-12-31'}
        for name in PERIODS:
            with self.subTest(period=name), tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
                day = cases.get(name, '2026-10-20')
                source = bar(day)
                if name == 'DAY' or name in cases:
                    source.pop('hour')
                    source.pop('minute')
                api = API([source], empty=[])
                receipt = self.capture(directory, name, api=api)
                payload = (Path(directory) / 'rows.rowbinary').read_bytes()
                values = struct.unpack('<2s6sIIIIIQQ' if name == 'DAY' else
                                       '<B2sB6sIIIIIQQ', payload)
                self.assertEqual(values[-6:], (3125, 3126, 3124, 3125, 123456, 321250))
                self.assertEqual(api.calls[0][:3], (PERIODS[name]['tdx_category'], 1, '510300'))
                self.assertEqual(receipt['rows'], 1)
                with gzip.open(Path(directory) / 'raw.jsonl.gz', 'rt', encoding='utf-8') as stream:
                    self.assertEqual(json.loads(stream.readline())['bars'][0], source)

    def test_preserves_native_lunch_clock_and_relational_exception(self):
        source = bar(clock='13:00')
        source['close'] = 3.127
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            receipt = self.capture(directory, bars=[source])
            self.assertEqual(receipt['first'], 202610201300)
            self.assertEqual(receipt['retained_issue_rows'], 1)
            issue = target.read_json(Path(directory) / 'issues.jsonl')
            self.assertEqual(issue['raw']['close'], 3.127)
            self.assertEqual(issue['action'], 'RETAINED')

    def test_old_metadata_start_date_never_filters_historical_bars(self):
        source = bar('2024-03-07')
        identity = dict(**FUND, target_start_date=20261015)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            receipt = target.capture_once(Path(directory), PERIODS['1MIN'], identity,
                                           THROUGH, API([source], empty=[]))
            self.assertEqual(receipt['first'], 202403071500)

    def test_partial_first_day_page_does_not_drop_earlier_requested_minutes(self):
        # Every returned page is shorter than requested, so offsets must use actual lengths.
        data = [bar('2024-03-06'), bar('2024-03-07', '09:31'),
                bar('2024-03-07', '09:32'), bar('2024-03-08', '09:31')]
        api = API(data, page_cap=2, empty=[])
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            receipt = self.capture(directory, api=api)
            self.assertEqual(receipt['rows'], 3)
            self.assertEqual(receipt['first'], 202403070931)
            self.assertEqual(receipt['boundary'], 'REQUESTED_WINDOW_START_REACHED')
            self.assertEqual([call[3] for call in api.calls], [0, 2, 0])

    def test_filters_current_future_and_unclosed_long_bars_without_fitting(self):
        for name, dates, expected in (
                ('DAY', ['2024-03-06', '2024-03-07', '2026-10-20', '2026-10-21'], 2),
                ('WEEK', ['2024-03-08', '2024-03-15', '2026-10-16', '2026-10-20'], 2),
                ('YEAR', ['2024-12-31', '2025-12-31', '2026-10-20'], 1)):
            with self.subTest(period=name), tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
                receipt = self.capture(directory, name, bars=[bar(day) for day in dates])
                self.assertEqual(receipt['rows'], expected)

    def test_rejected_source_values_remain_in_raw_and_issue_files(self):
        good, invalid = bar(clock='14:59'), bar()
        invalid['open'] = 0
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            receipt = self.capture(directory, bars=[good, invalid])
            self.assertEqual((receipt['rows'], receipt['rejected_rows']), (1, 1))
            issue = target.read_json(Path(directory) / 'issues.jsonl')
            self.assertEqual((issue['action'], issue['raw']['open']), ('REJECTED', 0))

    def test_duplicate_overlap_shifted_page_and_invalid_clock_are_rejected(self):
        cases = ([bar(), bar()], [bar(clock='25:00')])
        for data in cases:
            with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, self.assertRaises(
                    (ValueError, target.SourceRequestError)):
                self.capture(directory, bars=data)
        api = API([bar()])
        api.get_security_bars = mock.Mock(return_value=[bar()])
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, self.assertRaisesRegex(
                target.SourceRequestError, 'overlaps'):
            self.capture(directory, api=api)

    def test_anchor_detects_live_source_drift_before_receipt(self):
        api = API([bar()])
        changed = bar()
        changed['close'] = 3.126
        api.get_security_bars = mock.Mock(side_effect=[[bar()], [], [changed]])
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, self.assertRaisesRegex(
                target.SourceRequestError, 'shifted'):
            self.capture(directory, api=api)

    def test_current_unclosed_numeric_updates_do_not_force_retries(self):
        future = bar('2026-10-21')
        updated = dict(future, close=3.124)
        api = API([])
        api.get_security_bars = mock.Mock(side_effect=[[bar(), future], [], [bar(), updated]])
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            self.assertEqual(self.capture(directory, api=api)['rows'], 1)

    def test_none_requires_repetition_and_live_sentinel_and_is_labelled(self):
        api = API([bar()], empty=None)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            self.assertEqual(self.capture(directory, api=api)['boundary'],
                             'REPEATED_NONE_WITH_LIVE_SENTINEL')
        api.get_index_bars = mock.Mock(return_value=None)
        with self.assertRaisesRegex(target.SourceRequestError, 'sentinel'):
            target.read_page(api, PERIODS['1MIN'], 'SH', '510300', 800)

    def test_safety_limit_is_not_reported_as_a_source_boundary(self):
        data = [bar(clock='14:59'), bar()]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, \
                mock.patch.object(target, 'MAX_PAGES', 1), self.assertRaisesRegex(
                    target.SourceRequestError, 'safety limit'):
            self.capture(directory, bars=data)

    def test_interrupted_files_are_replaced_but_only_committed_receipts_are_reused(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, \
                mock.patch.object(target, 'durable_json', side_effect=save), \
                mock.patch.object(target, 'current_api', return_value=API([bar()], empty=[])) as connect:
            root = Path(directory)
            destination = root / '1MIN' / 'SH510300'
            destination.mkdir(parents=True)
            (destination / 'rows.rowbinary').write_bytes(b'incomplete')
            receipt, reused = target.capture_identity(root, PERIODS['1MIN'], FUND, THROUGH, 'plan')
            self.assertFalse(reused)
            self.assertEqual(receipt['rows'], 1)
            connect.reset_mock()
            second, reused = target.capture_identity(root, PERIODS['1MIN'], FUND, THROUGH, 'plan')
            self.assertTrue(reused)
            self.assertEqual(second, receipt)
            connect.assert_not_called()
            (destination / 'rows.rowbinary').write_bytes(b'0' * 46)
            with self.assertRaisesRegex(ValueError, 'artifact changed'):
                target.capture_identity(root, PERIODS['1MIN'], FUND, THROUGH, 'plan')
            connect.assert_not_called()

    def test_transient_pagination_drift_retries_whole_identity(self):
        real = target.capture_once
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, \
                mock.patch.object(target, 'durable_json', side_effect=save), \
                mock.patch.object(target, 'current_api', return_value=API([bar()], empty=[])), \
                mock.patch.object(target.time, 'sleep'), \
                mock.patch.object(target, 'capture_once', wraps=target.capture_once) as capture:
            def flaky(*args):
                if capture.call_count == 1:
                    raise target.SourceRequestError('page shifted')
                return real(*args)
            capture.side_effect = flaky
            receipt, _ = target.capture_identity(Path(directory), PERIODS['1MIN'], FUND, THROUGH, 'plan')
            self.assertEqual(receipt['rows'], 1)
            self.assertEqual(capture.call_count, 2)

    def test_corrupted_receipt_scope_is_not_refetched_or_overwritten(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, \
                mock.patch.object(target, 'durable_json', side_effect=save), \
                mock.patch.object(target, 'current_api', return_value=API([bar()], empty=[])) as connect:
            root = Path(directory)
            target.capture_identity(root, PERIODS['1MIN'], FUND, THROUGH, 'plan')
            connect.reset_mock()
            with self.assertRaisesRegex(ValueError, 'receipt scope'):
                target.capture_identity(root, PERIODS['1MIN'], FUND, THROUGH, 'other-plan')
            connect.assert_not_called()

    def test_partial_period_preserves_successes_and_retries_only_missing_identity(self):
        plan = dict(completed_through=THROUGH.isoformat(),
                    identities=[FUND, dict(market='SZ', code='159915')])
        def api(_reset=False):
            return API([bar()], empty=[])
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, \
                mock.patch.object(target, 'durable_json', side_effect=save), \
                mock.patch.object(target, 'current_api', side_effect=api), \
                mock.patch.object(target, 'close_apis'), redirect_stdout(io.StringIO()):
            real = target.capture_identity
            def failure(*args):
                if args[2]['market'] == 'SZ':
                    raise ConnectionError('endpoint unavailable')
                return real(*args)
            with mock.patch.object(target, 'capture_identity', side_effect=failure):
                first = target.capture_period(Path(directory), PERIODS['1MIN'], plan, 'plan', 2)
            self.assertEqual((first['identities'], first['source_errors']), (1, 1))
            second = target.capture_period(Path(directory), PERIODS['1MIN'], plan, 'plan', 2)
            self.assertEqual((second['identities'], second['source_errors'], second['reused_identities']),
                             (2, 0, 1))


class SnapshotTests(unittest.TestCase):
    def fixture(self, directory):
        root = Path(directory)
        path = root / 'run_fixture'
        path.mkdir()
        stocks = [dict(market='SH', code='510300', name='沪基金', type=5, valid=1,
                       startDate=20261015, endDate=99999999)]
        rules = [dict(market='SH', codepre='51', type=5), dict(market='SZ', codepre='159', type=5)]
        official = dict(markets={'SH': [dict(code='510300', name='沪基金')],
                                 'SZ': [dict(code='159915', name='深基金')]}, errors={})
        sources = {'SH': {('SH', '510300'): '沪基金'},
                   'SZ': {('SZ', '159915'): '深基金'}, 'BJ': {}}
        save(path / 'official-fund-directory.json', official)
        save(path / 'scope.json', target.discovery.classify_scope(stocks, rules, sources))
        save(path / 'tdx-fund-instruments.json', [dict(market=m, code=c, tdx_metadata=dict(
            code=c, volunit=100, decimal_point=3)) for m, c in [('SH', '510300'), ('SZ', '159915')]])
        for name in ('target-coverage.json', 'sample-details.json', 'tdx-directory-audit.json'):
            save(path / name, [])
        report = dict(status='HIKYUU_FUND_TDX_PREFLIGHT_PROBED_NO_WRITES', production_writes=False,
                      source_errors=0, missing_from_tdx_catalog=0, metadata_changed_during_probe=False,
                      target_start='2024-03-07', completed_through='2026-10-20',
                      official_module_sha256='official', sample_identities=4,
                      scope_sha256=target.sha256_file(path / 'scope.json'),
                      official_directory_sha256=target.sha256_file(path / 'official-fund-directory.json'),
                      by_period={name: {'statuses': {'EXACT_BOUNDARY': 4}} for name in PERIODS})
        save(path / 'report.json', report)
        db = SimpleNamespace(rows=lambda sql: rules if sql == target.RULE_SQL else stocks)
        return root, path, db, stocks, report

    def validate(self, root, path, db):
        with mock.patch.object(target.discovery, 'CONTROL', root), \
                mock.patch.object(target.discovery, 'completed_through',
                                  return_value=(THROUGH, dict(SH=20261020, SZ=20261020, BJ=20261020))), \
                mock.patch.object(target, 'official_module_hash', return_value='official'):
            return target.validate_snapshot(path, db)

    def test_missing_metadata_is_captured_but_not_invented_or_written(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root, path, db, _, _ = self.fixture(directory)
            plan = self.validate(root, path, db)
            self.assertEqual(len(plan['identities']), 2)
            missing = plan['identities'][1]
            self.assertEqual((missing['market'], missing['code'], missing['state']),
                             ('SZ', '159915', 'MISSING_TARGET'))
            self.assertIsNone(missing['target_type'])
            self.assertEqual(missing['classified_type'], 5)
            self.assertFalse(plan['local_kline_aggregation_allowed'])
            self.assertEqual(len(plan['periods']), 10)

    def test_snapshot_tampering_and_changed_live_metadata_fail_before_requests(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root, path, db, stocks, _ = self.fixture(directory)
            stocks[0]['type'] = 1
            with self.assertRaisesRegex(ValueError, 'metadata differs'):
                self.validate(root, path, db)
            stocks[0]['type'] = 5
            save(path / 'scope.json', [])
            with self.assertRaisesRegex(ValueError, 'file changed'):
                self.validate(root, path, db)

    def test_conflicting_metadata_and_future_cutoff_are_not_accepted(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root, path, db, stocks, report = self.fixture(directory)
            stocks[0]['valid'] = 0
            with self.assertRaisesRegex(ValueError, 'metadata differs'):
                self.validate(root, path, db)
            stocks[0]['valid'] = 1
            report['completed_through'] = '2026-10-21'
            save(path / 'report.json', report)
            with self.assertRaisesRegex(ValueError, 'cutoff exceeds'):
                self.validate(root, path, db)

    def test_cli_failure_is_one_concise_line_without_traceback(self):
        stream = io.StringIO()
        with mock.patch.object(sys, 'argv', ['collector', '--preflight-directory', 'fixture']), \
                mock.patch.object(target, 'run', side_effect=ConnectionError('unavailable')), \
                redirect_stdout(stream):
            self.assertEqual(target.main(), 1)
        self.assertEqual(len(stream.getvalue().splitlines()), 1)
        result = json.loads(stream.getvalue())
        self.assertFalse(result['production_writes'])
        self.assertEqual(result['error_type'], 'ConnectionError')

    def test_full_orchestration_is_read_only_and_keeps_metadata_pending(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root, path, db, _, _ = self.fixture(directory)
            plan = self.validate(root, path, db)
            # Keep this an orchestration test: full native pagination is exercised separately above.
            def period(output, row, contract, digest, workers):
                return dict(period=row['name'], source_errors=0, rejected_rows=0, retained_issue_rows=0)
            with mock.patch.object(target, 'CONTROL', root / 'capture'), \
                    mock.patch.object(target, 'capture_lock', side_effect=unlocked), \
                    mock.patch.object(target.discovery, 'MinuteDB', return_value=db), \
                    mock.patch.object(target.discovery, 'load_auth', return_value={}), \
                    mock.patch.object(target, 'validate_snapshot', return_value=plan), \
                    mock.patch.object(target, 'durable_json', side_effect=save), \
                    mock.patch.object(target, 'close_apis'), \
                    mock.patch.object(target, 'capture_period', side_effect=period):
                report = target.run(path, 2)
                self.assertFalse(report['production_writes'])
                self.assertFalse(report['publication_ready'])
                self.assertEqual(len(report['missing_metadata']), 1)
                self.assertEqual(report['status'], 'HIKYUU_FUND_TDX_HISTORY_CAPTURED_NOT_PUBLISHED')
                again = target.run(path, 2)
                self.assertEqual(again['plan_sha256'], report['plan_sha256'])
                # A different contract for the SAME output must never overwrite a capture.
                changed = dict(plan, tdx_host='other')
                with mock.patch.object(target, 'validate_snapshot', return_value=changed), \
                        self.assertRaisesRegex(ValueError, 'contract differs'):
                    target.run(path, 2)


if __name__ == '__main__':
    unittest.main()
