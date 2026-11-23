import unittest
from unittest.mock import Mock

import pandas as pd

from historical.hikyuu.ingest.collect_terminal_adjustment import CODE, FIELDS, read_bars


class AdjustmentCaptureTests(unittest.TestCase):
    def setUp(self):
        self.frame = pd.DataFrame(
            {field: [1, 2, 3] for field in FIELDS},
            index=['20200722', '20200723', '20200724'],
        )
        self.api = Mock()
        self.api.get_local_data.return_value = {CODE: self.frame}

    def test_read_preserves_source_and_requests_unfilled_adjustment(self):
        self.assertIs(read_bars(self.api, 'back_ratio', 'short'), self.frame)
        self.api.get_local_data.assert_called_once_with(
            FIELDS, [CODE], period='1d', start_time='20200720000000',
            end_time='20200731235959', count=-1,
            dividend_type='back_ratio', fill_data=False,
        )
        self.api.download_history_data.assert_not_called()

    def test_missing_event_rejected(self):
        self.api.get_local_data.return_value = {CODE: self.frame.drop('20200723')}
        with self.assertRaisesRegex(ValueError, 'span event'):
            read_bars(self.api, 'none', 'wide')

    def test_reform_cases_use_their_own_symbols_and_event_dates(self):
        for case, code, dates in (
            ('guanggang', '600894.SH', ['20060413', '20060417', '20060418']),
            ('langqi', '000523.SZ', ['20050901', '20051230', '20060104']),
        ):
            frame = self.frame.copy()
            frame.index = dates
            self.api.get_local_data.return_value = {code: frame}
            self.assertIs(read_bars(self.api, 'none', 'wide', case=case), frame)
            self.assertEqual(self.api.get_local_data.call_args.args[1], [code])
            self.api.get_local_data.return_value = {code: frame.drop(dates[1])}
            with self.assertRaisesRegex(ValueError, 'span event'):
                read_bars(self.api, 'none', 'wide', case=case)

    def test_full_history_requires_listing_anchor(self):
        with self.assertRaisesRegex(ValueError, 'listing-date anchor'):
            read_bars(self.api, 'none', 'wide', full_history=True)
        expanded = pd.concat([self.frame.iloc[[0]].rename(index={'20200722': '19991110'}), self.frame])
        self.api.get_local_data.return_value = {CODE: expanded}
        self.assertIs(read_bars(self.api, 'back', 'wide', full_history=True), expanded)
        self.assertEqual(self.api.get_local_data.call_args.kwargs['start_time'], '19991110000000')
        self.assertEqual(self.api.get_local_data.call_args.kwargs['end_time'], '20200807235959')

    def test_invalid_evidence_rejected(self):
        for frame in (self.frame.iloc[::-1], self.frame.iloc[[0, 0, 2]],
                      self.frame.rename(index={'20200722': '20190722'}),
                      self.frame.assign(open=float('nan'))):
            with self.subTest(index=list(frame.index)):
                self.api.get_local_data.return_value = {CODE: frame}
                with self.assertRaises(ValueError):
                    read_bars(self.api, 'back', 'wide')


if __name__ == '__main__':
    unittest.main()
