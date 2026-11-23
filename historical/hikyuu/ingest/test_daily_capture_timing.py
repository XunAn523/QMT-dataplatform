from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from historical.hikyuu.ingest.daily_capture_timing import Timings, TimedAPI, TimedSFTP
from historical.hikyuu.ingest.daily_market_capture_queue import capture_and_deliver
from historical.hikyuu.ingest.daily_market_bundle import sha
from historical.hikyuu.ingest.test_daily_market_bundle import DailyMarketBundleTests


class TimingTests(unittest.TestCase):
    def test_api_proxy_records_failed_download_and_query_without_changing_values(self):
        api = Mock()
        api.download_history_data.side_effect = RuntimeError('failed')
        api.get_market_data_ex.return_value = {'source': 1}
        timing = Timings()
        proxy = TimedAPI(api, timing)
        with self.assertRaises(RuntimeError): proxy.download_history_data('600519.SH','1m')
        self.assertEqual(proxy.get_market_data_ex([],[],period='1w'), {'source':1})
        self.assertEqual(timing.calls, {'download_1m':1,'query_1w':1})

    def test_sftp_proxy_preserves_bytes_and_context_close(self):
        client = Mock()
        stream = io.BytesIO()
        client.open.return_value = stream
        timing = Timings()
        with TimedSFTP(client,timing).open('file','wb') as out:
            out.write(b'original')
            out.seek(0)
            self.assertEqual(out.read(), b'original')
        self.assertTrue(stream.closed)
        self.assertEqual(timing.calls['sftp_write'],1)
        self.assertEqual(timing.calls['sftp_read'],1)
        self.assertEqual(timing.calls['sftp_close'],1)

    def test_timing_does_not_change_bundle_and_replay_does_not_recapture(self):
        report, raw = DailyMarketBundleTests().capture()
        at = datetime(2026,11,4,16,tzinfo=timezone(timedelta(hours=8)))
        bundles = []
        def deliver(files):
            bundles.append(files)
            return sha(files['bundle.json'])
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            with patch('historical.hikyuu.ingest.daily_market_capture_queue.collect_candidate',return_value=(report,raw)) as capture:
                baseline=capture_and_deliver(Mock(),'000001.SH','2026-11-04',at,Path(tmp)/'a',
                    lock_factory=lambda code:nullcontext(),deliver=deliver)
                timing=Timings()
                measured=capture_and_deliver(Mock(),'000001.SH','2026-11-04',at,Path(tmp)/'b',
                    lock_factory=lambda code:nullcontext(),deliver=deliver,timings=timing)
                replay=capture_and_deliver(Mock(),'000001.SH','2026-11-04',at,Path(tmp)/'b',
                    lock_factory=lambda code:nullcontext(),deliver=deliver,timings=Timings())
                self.assertEqual(capture.call_count,2)
        self.assertEqual(baseline['bundle_sha256'],measured['bundle_sha256'])
        self.assertEqual(bundles[0],bundles[1])
        self.assertTrue(replay['replay'])
        for name in ('symbol_lock_wait','capture_total','bundle_encode','source_disk_write','source_validate','state_disk_write','delivery_total'):
            self.assertIn(name,timing.calls)


if __name__ == '__main__': unittest.main()
