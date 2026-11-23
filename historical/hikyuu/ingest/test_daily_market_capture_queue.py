from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from historical.hikyuu.ingest.daily_market_bundle import sha
from historical.hikyuu.ingest.daily_market_capture_queue import capture_and_deliver, SourceDayRollover
from historical.hikyuu.ingest.test_daily_market_bundle import DailyMarketBundleTests


class DailyCaptureQueueTests(unittest.TestCase):
    def test_recheck_redelivers_immutable_bundle_without_recapture(self):
        report, raw = DailyMarketBundleTests().capture()
        at = datetime(2026,11,4,16,tzinfo=timezone(timedelta(hours=8)))
        @contextmanager
        def lock(code):
            yield
        sent = []
        def send(files):
            sent.append(sha(files['bundle.json']))
            return sent[-1]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            with patch('historical.hikyuu.ingest.daily_market_capture_queue.collect_candidate',return_value=(report,raw)) as capture:
                capture_and_deliver(Mock(),'000001.SH','2026-11-04',at,tmp,lock_factory=lock,deliver=send)
                result = capture_and_deliver(Mock(),'000001.SH','2026-11-04',at,tmp,lock_factory=lock,deliver=send,recheck_delivered=True)
                self.assertEqual(capture.call_count,1)
            self.assertEqual(sent,[sent[0],sent[0]])
            self.assertTrue(result['replay'])

    def test_uncertain_delivery_reuses_staged_data_without_recapture(self):
        report,raw = DailyMarketBundleTests().capture()
        api = Mock()
        at = datetime(2026,11,4,16,tzinfo=timezone(timedelta(hours=8)))
        events=[]
        @contextmanager
        def lock(code):
            events.append(('locked',code))
            try: yield
            finally: events.append(('unlocked',code))
        delivered=[]
        def send(files):
            delivered.append(sha(files['bundle.json']))
            if len(delivered)==1: raise TimeoutError('delivery outcome unknown')
            return delivered[-1]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            with patch('historical.hikyuu.ingest.daily_market_capture_queue.collect_candidate',return_value=(report,raw)) as capture:
                with self.assertRaises(TimeoutError):
                    capture_and_deliver(api,'000001.SH','2026-11-04',at,tmp,lock_factory=lock,deliver=send)
                state = capture_and_deliver(api,'000001.SH','2026-11-04',at,tmp,lock_factory=lock,deliver=send)
                again = capture_and_deliver(api,'000001.SH','2026-11-04',at,tmp,lock_factory=lock,deliver=send)
            self.assertEqual(capture.call_count,1)
            self.assertEqual(delivered,[delivered[0],delivered[0]])
            self.assertEqual(state['status'],'DELIVERED_NOT_PUBLISHED')
            self.assertTrue(again['replay'])
            self.assertFalse(state['database_written'])
            self.assertFalse(state['cache_deleted'])
            self.assertEqual(events,[('locked','000001.SH'),('unlocked','000001.SH')])

    def test_symbol_lock_is_required_before_any_capture(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            api=Mock()
            with self.assertRaisesRegex(ValueError,'lock'):
                capture_and_deliver(api,'000001.SH','2026-11-04',datetime.now(timezone.utc),tmp,
                                    lock_factory=lambda code:None,deliver=lambda files:'')
            api.download_history_data.assert_not_called()

    def test_same_day_guard_reads_clock_inside_lock_and_refuses_rollover(self):
        zone=timezone(timedelta(hours=8))
        before=datetime(2026,11,4,23,59,tzinfo=zone)
        after=datetime(2026,11,5,0,1,tzinfo=zone)
        report,raw=DailyMarketBundleTests().capture()
        events=[]
        @contextmanager
        def lock(code):
            events.append('locked')
            try: yield
            finally: events.append('unlocked')
        times=iter([before,after])
        def changing_clock():
            self.assertEqual(events,['locked'])
            return next(times)
        send=Mock()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            with patch('historical.hikyuu.ingest.daily_market_capture_queue.collect_candidate',return_value=(report,raw)) as capture:
                with self.assertRaises(SourceDayRollover):
                    capture_and_deliver(Mock(),'000001.SH','2026-11-04',changing_clock,root,
                                        lock_factory=lock,deliver=send,require_same_day=True)
                self.assertEqual(capture.call_args.args[3],before)
            send.assert_not_called()
            self.assertFalse(any(Path(root).rglob('state.json')))


if __name__ == '__main__':
    unittest.main()
