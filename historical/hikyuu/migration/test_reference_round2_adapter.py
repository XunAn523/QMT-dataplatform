import datetime as dt
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

from reference_round2_adapter import ReferenceRound2Adapter, connect_reference_round2


class Frame:
    def __init__(self, rows):
        self.rows = rows
        self.columns = {'time', 'open', 'high', 'low', 'close', 'amount', 'vol'}

    def to_dict(self, orient):
        assert orient == 'records'
        return self.rows


def bar(hour=9, minute=31):
    return dict(time=dt.datetime(2026, 11, 6, hour, minute,
                                 tzinfo=ZoneInfo('Asia/Shanghai')),
                open=45, high=46, low=44, close=45, amount=12000, vol=123)


class Round2AdapterTests(unittest.TestCase):
    def setUp(self):
        self.reference, self.bars = Mock(), Mock()
        self.adapter = ReferenceRound2Adapter(self.reference, self.bars)

    def test_minutes_convert_and_pass_pagination_without_scaling(self):
        self.bars.get_security_bars.return_value = Frame([bar()])
        row = self.adapter.get_security_bars(8, 2, '920085', 800, 800)[0]
        self.bars.get_security_bars.assert_called_once_with(
            '1m', 2, '920085', 800, 800, index=False)
        self.assertEqual((row['year'], row['hour'], row['minute']), (2026, 9, 31))
        self.assertEqual((row['vol'], row['amount']), (123, 12000))

    def test_day_and_index_route(self):
        self.bars.get_security_bars.return_value = Frame([bar(0, 0)])
        self.adapter.get_index_bars(9, 1, '000001', 0, 10)
        self.bars.get_security_bars.assert_called_once_with(
            'day', 1, '000001', 0, 10, index=True)

    def test_source_string_timestamps_and_zone_are_accepted(self):
        sample=bar()
        sample['time']='2026-11-06 01:31:00+00:00'
        self.bars.get_security_bars.return_value=Frame([sample])
        row=self.adapter.get_security_bars(8,2,'920085',0,10)[0]
        self.assertEqual((row['year'],row['month'],row['day'],row['hour'],row['minute']),
                         (2026,11,6,9,31))
        sample['time']='2026-11-06'
        row=self.adapter.get_security_bars(9,2,'920085',0,10)[0]
        self.assertEqual((row['hour'],row['minute']),(0,0))

    def test_invalid_string_timestamp_is_rejected(self):
        sample=bar()
        sample['time']='not-a-timestamp'
        self.bars.get_security_bars.return_value=Frame([sample])
        with self.assertRaisesRegex(ValueError,'invalid timestamp'):
            self.adapter.get_security_bars(8,2,'920085',0,10)

    def test_duplicate_time_and_invalid_values_rejected(self):
        self.bars.get_security_bars.return_value = Frame([bar(), bar()])
        with self.assertRaises(ValueError):
            self.adapter.get_security_bars(8, 2, '920085', 0, 10)
        broken = bar(); broken['vol'] = float('nan')
        self.bars.get_security_bars.return_value = Frame([broken])
        with self.assertRaises(ValueError):
            self.adapter.get_security_bars(8, 2, '920085', 0, 10)

    def test_errors_are_not_treated_as_empty(self):
        self.bars.get_security_bars.side_effect = RuntimeError('offline')
        with self.assertRaises(RuntimeError):
            self.adapter.get_security_bars(8, 2, '920085', 0, 10)

    def test_reference_client_and_disconnect(self):
        self.adapter.get_finance_info(2, '920085')
        self.reference.get_finance_info.assert_called_once_with(2, '920085')
        self.bars.disconnect.side_effect = RuntimeError('error')
        with self.assertRaises(RuntimeError):
            self.adapter.disconnect()
        self.reference.disconnect.assert_called_once()

    def test_factory_cleans_up_both_connections_on_round2_failure(self):
        self.bars.connect.return_value=False
        with self.assertRaises(ConnectionError):
            connect_reference_round2(lambda:self.reference,'host',7709,
                                     round2_factory=lambda **_:self.bars)
        self.bars.disconnect.assert_called_once()
        self.reference.disconnect.assert_called_once()

    def test_factory_does_not_hide_missing_or_failed_bar_connection(self):
        self.bars.connect.side_effect=TimeoutError('network')
        with self.assertRaises(TimeoutError):
            connect_reference_round2(lambda:self.reference,'host',7709,
                                     round2_factory=lambda **_:self.bars)
        self.reference.disconnect.assert_called_once()

    def test_overlay_requires_pinned_distributions_from_that_directory(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            from stage_reference_round2_sdk import tree_hash
            root=Path(directory).resolve()/'temp'
            root.mkdir()
            digest, _ = tree_hash(root)
            final=root.parent/('round2-'+digest)
            root.rename(final)
            root=final
            fake_dist=Mock()
            fake_dist.locate_file.return_value=root
            fake_module=Mock()
            self.bars.connect.return_value=True
            fake_module.Round2Client.return_value=self.bars
            def version(name):
                return {'tdxhub-sdk':'0.5.1', 'tenacity':'9.2.1'}[name]
            try:
                with patch('importlib.metadata.version', side_effect=version), \
                     patch('importlib.metadata.distribution', return_value=fake_dist), \
                     patch.dict(sys.modules, {'tdxhub':Mock(), 'tdxhub.tdx':Mock(),
                                              'tdxhub.tdx.round2':fake_module}):
                    value=connect_reference_round2(lambda:self.reference,'host',7709,
                                                   sdk_root=root)
                    self.assertIs(value.bars_client,self.bars)
                    value.disconnect()
                    fake_dist.locate_file.return_value=root.parent
                    with self.assertRaisesRegex(ConnectionError,'SDK validation failed'):
                        connect_reference_round2(lambda:self.reference,'host',7709,
                                                 sdk_root=root)
            finally:
                if str(root) in sys.path:
                    sys.path.remove(str(root))

    def test_existing_admission_validation_accepts_complete_sessions(self):
        from hikyuu_daily_incremental import capture_equity_identity

        for category, name, clocks in (
            (9, 'DAY', [dt.datetime(2026, 11, 6)]),
            (8, '1MIN', [dt.datetime(2026, 11, 6, h, m)
                         for h, minutes in ((9, range(31, 60)), (10, range(60)),
                                            (11, range(31)), (13, range(1, 60)),
                                            (14, range(60)), (15, range(1)))
                         for m in minutes]),
            (0, '5MIN', [dt.datetime(2026, 11, 6, h, m)
                         for h, minutes in ((9, range(35, 60, 5)), (10, range(0, 60, 5)),
                                            (11, range(0, 31, 5)), (13, range(5, 60, 5)),
                                            (14, range(0, 60, 5)), (15, range(1)))
                         for m in minutes]),
        ):
            with self.subTest(period=name):
                rows = [dict(bar(), time=clock) for clock in clocks]
                self.bars.get_security_bars.return_value = Frame(rows)
                result = capture_equity_identity(
                    self.adapter, {'name': name, 'tdx_category': category},
                    ['2026-11-06'], 'BJ', '920085')
                self.assertEqual(result['receipt']['rows'], len(clocks))
                self.assertEqual(result['receipt']['response'], 'BARS')

    def test_listing_day_reached_on_second_800_row_page(self):
        from hikyuu_daily_incremental import capture_equity_identity
        latest = dt.datetime(2026, 11, 9, 10, 25)
        newer = [dict(bar(), time=latest - dt.timedelta(minutes=i))
                 for i in reversed(range(800))]
        clocks = [dt.datetime(2026, 11, 6, h, m)
                  for h, minutes in ((9, range(31, 60)), (10, range(60)),
                                     (11, range(31)), (13, range(1, 60)),
                                     (14, range(60)), (15, range(1)))
                  for m in minutes]
        older = [dict(bar(), time=clock) for clock in clocks]
        self.bars.get_security_bars.side_effect = [Frame(newer), Frame(older)]
        result = capture_equity_identity(
            self.adapter, {'name': '1MIN', 'tdx_category': 8},
            ['2026-11-06'], 'BJ', '920085')
        self.assertEqual(result['receipt']['rows'], 240)
        self.assertEqual(result['requests'], 2)
        self.assertEqual([c.args[3] for c in self.bars.get_security_bars.call_args_list],
                         [0, 800])

    def test_overlapping_pages_cannot_approve_listing(self):
        from hikyuu_daily_incremental import capture_equity_identity
        latest = dt.datetime(2026, 11, 9, 10, 25)
        newer = [dict(bar(), time=latest - dt.timedelta(minutes=i))
                 for i in reversed(range(800))]
        self.bars.get_security_bars.side_effect = [Frame(newer), Frame(newer)]
        with self.assertRaisesRegex(ValueError, 'pagination duplicated'):
            capture_equity_identity(
                self.adapter, {'name': '1MIN', 'tdx_category': 8},
                ['2026-11-06'], 'BJ', '920085')

    def test_real_listing_coverage_pipeline_accepts_complete_round2_data(self):
        from sync_hikyuu_daily_stock_metadata import tdx_coverage
        day = [dt.datetime(2026, 11, 6)]
        minutes = [dt.datetime(2026, 11, 6, h, m)
                   for h, vals in ((9, range(31, 60)), (10, range(60)),
                                   (11, range(31)), (13, range(1, 60)),
                                   (14, range(60)), (15, range(1))) for m in vals]
        fives = [dt.datetime(2026, 11, 6, h, m)
                 for h, vals in ((9, range(35, 60, 5)), (10, range(0, 60, 5)),
                                 (11, range(0, 31, 5)), (13, range(5, 60, 5)),
                                 (14, range(0, 60, 5)), (15, range(1))) for m in vals]
        self.bars.get_security_bars.side_effect = [
            Frame([dict(bar(), time=clock) for clock in clocks])
            for clocks in (day, minutes, fives)]
        approvals = [dict(market='BJ', code='920085', type=11, startDate=20261106)]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as output:
            result, dates = tdx_coverage(approvals, Path(output),
                                         connector=lambda: self.adapter)
        self.assertEqual(dates, ['2026-11-06'])
        self.assertEqual({k: v[0]['rows'] for k, v in result.items()},
                         {'DAY': 1, '1MIN': 240, '5MIN': 48})
        self.bars.disconnect.assert_called_once()
        self.reference.disconnect.assert_called_once()


if __name__ == '__main__':
    unittest.main()
