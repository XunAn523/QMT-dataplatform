from contextlib import redirect_stdout
import datetime as dt
import gzip
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import collect_hikyuu_tdx_extended_history as task


IDENTITY = dict(market='SH', code='600001', type=1, kind='EQUITY', valid=1, name='test')
PERIOD = dict(name='DAY', target_table='day_k', tdx_category=9)
THROUGH = dt.date(2026, 10, 21)


def bar(day, **changes):
    result = dict(year=int(day[:4]), month=int(day[5:7]), day=int(day[8:]), hour=0, minute=0,
                  open=12.123, high=13.123, low=11.123, close=12.234, amount=1000.5, vol=123)
    result.update(changes)
    return result


def save(path, value):
    path.write_text(json.dumps(value), encoding='utf-8')


class CaptureTests(unittest.TestCase):
    def capture(self, bars, period=PERIOD):
        api = Mock()
        api.get_security_bars.side_effect = [bars, [], []]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, \
                patch.object(task, 'current_api', return_value=api):
            output = Path(directory)
            result = task.capture_once(IDENTITY, period, THROUGH, output)
            files = {path.name:path.read_bytes() for path in output.iterdir()}
        return result, files, api

    def test_full_history_does_not_reapply_2024_start_and_filters_unclosed_dates(self):
        source = [bar('1992-01-02'), bar('2024-03-07'), bar('2026-10-22')]
        result, files, _ = self.capture(source)
        self.assertEqual(result['rows'], 2)
        self.assertEqual(result['first'], 199201020000)
        self.assertEqual(result['last'], 202403070000)
        self.assertEqual(len(files['sh600001.rowbinary']), 2*44)
        raw = json.loads(gzip.decompress(files['sh600001.raw.jsonl.gz']).decode().splitlines()[0])
        self.assertEqual(raw['bars'], source)

    def test_long_periods_are_native_and_closed(self):
        result, files, _ = self.capture([bar('2023-12-29'), bar('2024-12-31'), bar('2025-12-31'),
                                        bar('2026-10-21')], dict(name='YEAR', tdx_category=11))
        self.assertEqual(result['rows'], 3)
        self.assertEqual(result['first'], 202312290000)
        self.assertEqual(result['last'], 202512310000)
        self.assertEqual(len(files['sh600001.rowbinary']), 3*46)

    def test_native_ohlc_issue_is_preserved_and_unencodable_bar_is_held(self):
        result, files, _ = self.capture([bar('2024-03-07', close=14.123),
                                       bar('2024-03-08', open=0)])
        self.assertEqual(result['rows'], 1)
        self.assertEqual(sum(result['rejected'].values()), 1)
        self.assertEqual(sum(result['retained_issues'].values()), 1)
        lines = [json.loads(line) for line in gzip.decompress(files['sh600001.issues.jsonl.gz']).decode().splitlines()]
        self.assertEqual(lines[0]['raw']['close'], 14.123)
        self.assertEqual(lines[1]['raw']['open'], 0)

    def test_index_and_beijing_use_correct_method_and_market_mapping(self):
        api = Mock()
        api.get_index_bars.return_value = []
        api.get_security_bars.return_value = []
        task.getter(api, dict(market='BJ', code='899050', kind='INDEX'), PERIOD, 0, 800)
        api.get_index_bars.assert_called_once_with(9, 2, '899050', 0, 800)
        task.getter(api, dict(market='SZ', code='000001', kind='EQUITY'), PERIOD, 0, 800)
        api.get_security_bars.assert_called_once_with(9, 0, '000001', 0, 800)

    def test_none_is_not_empty_and_empty_requires_confirmation(self):
        for replies in ([None], [[], None], [[], [bar('2024-03-07')]],
                        [[bar('2024-03-07')], [bar('2020-01-02')]]):
            with self.subTest(replies=replies), tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
                api = Mock(get_security_bars=Mock(side_effect=replies))
                with patch.object(task, 'current_api', return_value=api), self.assertRaises(ConnectionError):
                    task.capture_once(IDENTITY, PERIOD, THROUGH, Path(directory))

    def test_duplicate_or_unordered_source_is_not_fitted_or_silently_deduplicated(self):
        for bars in ([bar('2024-03-08'), bar('2024-03-07')], [bar('2024-03-07')]*2):
            with self.subTest(bars=bars), self.assertRaisesRegex(ValueError, 'duplicate'):
                self.capture(bars)

    def test_only_read_connection_failures_are_retried(self):
        for error, calls in [(ConnectionError('timeout'), 3), (ValueError('bad shape'), 1)]:
            with self.subTest(error=error), patch.object(task, 'capture_once', side_effect=error) as fetch, \
                    patch.object(task, 'current_api'), patch.object(task.time, 'sleep'):
                result = task.capture(IDENTITY, PERIOD, THROUGH, Path('.'))
            self.assertEqual(result['status'], 'SOURCE_ERROR')
            self.assertEqual(fetch.call_count, calls)

    def test_inventory_hashes_scope_and_cutoff_are_required(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            output = root/'run_test'
            output.mkdir()
            for name in ('ranges-and-review.jsonl.gz', 'day-counts.jsonl.gz',
                         'tdx-depth-samples.jsonl', 'tdx-depth-samples-summary.json'):
                (output/name).write_bytes(b'test')
            snapshot = dict(through='2026-10-21')
            save(output/'snapshot-before.json', snapshot)
            save(output/'snapshot-after.json', snapshot)
            save(output/'scope.json', [IDENTITY])
            save(output/'report.json', dict(status='HIKYUU_KLINE_COVERAGE_INVENTORIED_NOT_A_COMPLETENESS_CERTIFICATE',
                production_writes=False, captured_through='2026-10-21', scope_by_kind={'EQUITY':1}))
            proof = {path.name:task.sha256_file(path) for path in output.iterdir() if path.name!='report.json'}
            save(output/'evidence-sha256.json', proof)
            with patch.object(task, 'INVENTORY_ROOT', root):
                scope, cutoff = task.read_inventory(output)
                self.assertEqual(scope, [IDENTITY])
                self.assertEqual(cutoff, '2026-10-21')
                (output/'scope.json').write_text('[]', encoding='utf-8')
                with self.assertRaisesRegex(ValueError, 'file changed'):
                    task.read_inventory(output)

    def test_summary_does_not_claim_oldest_date_for_all_securities(self):
        result = task.summarize([
            dict(kind='EQUITY', status='SOURCE_BARS', first=199201020000, last=202610210000),
            dict(kind='EQUITY', status='SOURCE_BARS', first=202610210000, last=202610210000)])
        self.assertEqual(result['EQUITY']['first_range'], ['1992-01-02', '2026-10-21'])


if __name__ == '__main__':
    unittest.main()
