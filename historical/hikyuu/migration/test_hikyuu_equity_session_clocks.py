"""Replay the TDX SH600293 2026-10-19 noon-boundary clock shape."""
import datetime as dt
from pathlib import Path
import struct
import tempfile
import unittest
from unittest import mock

from hikyuu_daily_incremental import (
    capture_equity_period, capture_index_period, enabled_periods,
    expected_index_stamps, load_registry)
from run_hikyuu_daily_incremental import run


DAY = '2026-10-19'
OBSERVED_PERIODS = (('1MIN', 240), ('5MIN', 48), ('15MIN', 16),
                    ('30MIN', 8), ('60MIN', 4))


class SourceAPI:
    def __init__(self, by_code):
        self.by_code = by_code

    def get_security_bars(self, category, market, code, offset, count):
        values = self.by_code[code]
        end = max(0, len(values) - offset)
        return values[max(0, end-count):end]

    def disconnect(self):
        pass

    get_index_bars = get_security_bars


def bars_for(stamps):
    bars = []
    for stamp in sorted(stamps):
        moment = dt.datetime.strptime(str(stamp), '%Y%m%d%H%M')
        bars.append(dict(year=moment.year, month=moment.month, day=moment.day,
                         hour=moment.hour, minute=moment.minute,
                         open=10.1, high=11.2, low=9.3, close=10.4,
                         amount=123456, vol=789))
    return bars


class EquitySessionClockTests(unittest.TestCase):
    def period(self, name):
        return next(period for period in enabled_periods(load_registry())
                    if period['name'] == name)

    def capture(self, stamps, period='1MIN', *, workers=1):
        by_code = {'600293': bars_for(stamps)}
        api = SourceAPI(by_code)
        with tempfile.TemporaryDirectory() as directory:
            result = capture_equity_period(
                api, self.period(period), [DAY], [('SH', '600293', 1)],
                Path(directory), workers=workers,
                connector=lambda: SourceAPI(by_code))
            payload = (Path(directory) / result['files'][0]['file']).read_bytes()
        return result, payload

    def test_actual_noon_variant_is_retained_without_timestamp_or_value_changes(self):
        for name, rows in OBSERVED_PERIODS:
            expected = expected_index_stamps(name, DAY)
            source = expected - {202610191130} | {202610191300}
            for workers in (1, 2):
                with self.subTest(period=name, workers=workers):
                    result, payload = self.capture(source, period=name, workers=workers)
                    self.assertEqual(result['files'][0]['rows'], rows)
                    clocks = set()
                    for offset in range(0, len(payload), 46):
                        row = struct.unpack_from('<B2sB6sIIIIIQQ', payload, offset)
                        moment = dt.datetime.fromtimestamp(
                            row[4], dt.timezone(dt.timedelta(hours=8)))
                        clocks.add(int(moment.strftime('%Y%m%d%H%M')))
                        self.assertEqual(row[5:], (10100, 11200, 9300, 10400,
                                                   123456, 789000))
                    self.assertEqual(clocks, source)
                    variants = result['session_clock_variants']
                    self.assertEqual(len(variants), 1)
                    self.assertEqual(variants[0]['missing_clocks'], ['1130'])
                    self.assertEqual(variants[0]['extra_clocks'], ['1300'])
                    self.assertEqual(variants[0]['identity'], 'SH600293')
                    self.assertEqual(variants[0]['policy'],
                                     'TDX_' + name + '_1130_ABSENT_1300_PRESENT')

    def test_existing_standard_and_opening_auction_shapes_are_unchanged(self):
        for name, _ in OBSERVED_PERIODS:
            expected = expected_index_stamps(name, DAY)
            allowed = [expected]
            if name == '1MIN':
                allowed.append(expected | {202610190930})
            for stamps in allowed:
                with self.subTest(period=name, rows=len(stamps)):
                    result, _ = self.capture(stamps, period=name)
                    self.assertFalse(result['session_clock_variants'])
                    self.assertEqual(result['files'][0]['rows'], len(stamps))

    def test_noon_variant_can_include_existing_0930_bar(self):
        source = (expected_index_stamps('1MIN', DAY) - {202610191130}
                  | {202610190930, 202610191300})
        result, _ = self.capture(source)
        self.assertEqual(result['files'][0]['rows'], 241)
        self.assertEqual(result['session_clock_variants'][0]['extra_clocks'],
                         ['0930', '1300'])

    def test_other_missing_extra_and_unclosed_shapes_still_stop(self):
        expected = expected_index_stamps('1MIN', DAY)
        cases = (
            expected - {202610191130},
            expected | {202610191300},
            expected - {202610191130, 202610191000} | {202610191300},
            expected - {202610191130, 202610191000}
            | {202610191300, 202610191215},  # Still 240; count alone is not enough.
            expected - {202610191500},
        )
        for stamps in cases:
            with self.subTest(missing=expected-stamps, extra=stamps-expected):
                with self.assertRaisesRegex(ValueError, 'session is partial'):
                    self.capture(stamps)

    def test_equity_rule_does_not_relax_unobserved_index_sessions(self):
        for name, _ in OBSERVED_PERIODS:
            stamps = expected_index_stamps(name, DAY) - {202610191130} | {202610191300}
            with self.subTest(period=name):
                api = SourceAPI({'000001': bars_for(stamps)})
                with tempfile.TemporaryDirectory() as directory:
                    with self.assertRaisesRegex(ValueError, 'coverage is partial'):
                        capture_index_period(api, self.period(name), [DAY],
                                             [('SH', '000001')], Path(directory))

    def test_native_variants_do_not_allow_other_gaps_or_extra_0930(self):
        for name, _ in OBSERVED_PERIODS:
            expected = expected_index_stamps(name, DAY)
            noon = expected - {202610191130} | {202610191300}
            other = min(expected - {202610191130, 202610191500})
            rejected = [noon - {other}, noon - {202610191500},
                        expected - {202610191130}, expected | {202610191300},
                        noon - {other} | {202610191215}]
            if name != '1MIN':
                rejected.append(noon | {202610190930})
            for source in rejected:
                with self.subTest(period=name, source=source):
                    with self.assertRaisesRegex(ValueError, 'session is partial'):
                        self.capture(source, period=name)

    def test_unrecognized_shape_error_includes_clock_differences(self):
        source = expected_index_stamps('1MIN', DAY) - {202610191000}
        with self.assertRaisesRegex(ValueError, 'missing=1000'):
            self.capture(source)

    def test_prepare_failure_preserves_verified_reference_write_state(self):
        for writes in (False, True):
            reference = dict(production_writes=writes, completed_writes=int(writes))
            with self.subTest(writes=writes), mock.patch(
                    'run_hikyuu_daily_incremental.sync_stock_directory',
                    return_value={'production_writes': False}), mock.patch(
                    'run_hikyuu_daily_incremental.sync_reference_updates',
                    return_value=reference), mock.patch(
                        'run_hikyuu_daily_incremental.prepare',
                        side_effect=ValueError('session stopped')), mock.patch(
                            'run_hikyuu_daily_incremental.publish') as publisher:
                result = run(execute=True)
            self.assertEqual(result['production_writes'], writes)
            self.assertEqual(result['failed_stage'], 'kline_prepare')
            self.assertEqual(result['error'], 'session stopped')
            self.assertFalse(result['do_not_rerun'])
            publisher.assert_not_called()


if __name__ == '__main__':
    unittest.main()
