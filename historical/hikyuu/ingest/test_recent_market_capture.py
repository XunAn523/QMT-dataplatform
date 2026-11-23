from datetime import datetime, timedelta, timezone
from contextlib import contextmanager
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest.run_recent_market_capture import ProgressReporter, history_snapshot, quiet, shared_symbol, tasks


class RecentCaptureTests(unittest.TestCase):
    def test_holdings_all_days_precede_remaining_and_market_calendars_are_used(self):
        plan = dict(start='2026-10-28', end='2026-10-29', holdings=['600519.SH'],
                    securities=[dict(symbol='600519.SH'), dict(symbol='920339.BJ')])
        calendar = dict(markets={'SH': dict(days=['2026-10-28', '2026-10-29']),
                                 'BJ': dict(days=['2026-10-29'])})
        self.assertEqual(list(tasks(plan, calendar, '2026-10-28', '2026-10-29')), [
            ('holdings', '2026-10-28', ['600519.SH']),
            ('holdings', '2026-10-29', ['600519.SH']),
            ('remaining', '2026-10-29', ['920339.BJ']),
        ])
        with self.assertRaisesRegex(ValueError, 'outside frozen plan'):
            list(tasks(plan, calendar, '2026-10-27', '2026-10-29'))
        with self.assertRaisesRegex(ValueError, 'outside frozen plan'):
            list(tasks(plan, calendar, '2026-10-28', '2026-10-29', ['999999.SH']))

    def test_pause_starts_before_daily_and_requires_aware_time(self):
        zone = timezone(timedelta(hours=8))
        self.assertFalse(quiet(datetime(2026, 11, 6, 14, 40, tzinfo=zone)))
        self.assertFalse(quiet(datetime(2026, 11, 6, 15, 19, tzinfo=zone)))
        self.assertTrue(quiet(datetime(2026, 11, 6, 15, 20, tzinfo=zone)))
        self.assertTrue(quiet(datetime(2026, 11, 6, 17, 59, tzinfo=zone)))
        self.assertFalse(quiet(datetime(2026, 11, 6, 18, 0, tzinfo=zone)))
        with self.assertRaises(ValueError): quiet(datetime(2026, 11, 6, 14, 40))

    def test_history_snapshot_does_not_hold_the_runner_lock_for_the_full_run(self):
        state = {'held': False}
        @contextmanager
        def guard(*_):
            state['held'] = True
            try: yield 'FINISHED_LOCKED'
            finally: state['held'] = False
        with patch('historical.hikyuu.ingest.run_recent_market_capture.history_guard', guard):
            with history_snapshot('history', 'source') as mode:
                self.assertEqual(mode, 'FINISHED_LOCKED')
                self.assertFalse(state['held'])

    def test_source_access_is_nested_inside_shared_history_and_symbol_locks(self):
        events = []
        @contextmanager
        def guard(*_):
            events.append('history-enter')
            try: yield 'ACTIVE_COOPERATIVE'
            finally: events.append('history-exit')
        @contextmanager
        def symbol(*args, **kwargs):
            events.append('symbol-enter')
            try: yield
            finally: events.append('symbol-exit')
        with patch('historical.hikyuu.ingest.run_recent_market_capture.history_guard', guard), \
             patch('historical.hikyuu.ingest.run_recent_market_capture.symbol_lock', symbol), \
             patch('historical.hikyuu.ingest.run_recent_market_capture.require_active_cooperative',
                   side_effect=lambda *_:events.append('attested')):
            with shared_symbol('history', 'source', '600900.SH', 'stop',
                               check_history=lambda:events.append('checked'), paused=lambda:False):
                events.append('capture')
        self.assertEqual(events, ['checked', 'history-enter', 'symbol-enter', 'attested',
                                  'capture', 'symbol-exit', 'history-exit'])

    def test_repetitive_review_logs_are_bounded_without_hiding_counts(self):
        visible = []
        reporter = ProgressReporter(visible.append)
        for _ in range(101): reporter(dict(status='ACK_REQUIRES_REVIEW', code='600900.SH'))
        self.assertEqual([value['occurrences'] for value in visible], [1, 2, 3, 100])
        self.assertEqual(reporter.counts['ACK_REQUIRES_REVIEW'], 101)


if __name__ == '__main__':
    unittest.main()
