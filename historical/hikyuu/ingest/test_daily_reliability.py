from contextlib import ExitStack, redirect_stdout, nullcontext
from datetime import datetime
import io
import json
import os
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace, ModuleType
import unittest
from unittest.mock import Mock, patch
from urllib.error import URLError

from historical.hikyuu.ingest.daily_automation import notify_once, ZONE
from historical.hikyuu.ingest.daily_transport_retry import retry_transport
from historical.hikyuu.ingest.run_daily_automatic_server import phase_result


class ReliabilityTests(unittest.TestCase):
    def test_same_day_transport_retry_survives_long_outage_and_stops_at_cutoff(self):
        from datetime import datetime, timedelta, timezone
        from historical.hikyuu.ingest.daily_transport_retry import retry_daily_transport
        zone = timezone(timedelta(hours=8))
        current = [datetime(2026,11,16,16,0,tzinfo=zone)]
        operation = Mock(side_effect=[ConnectionRefusedError()] * 6 + ['ok'])
        def sleep(seconds): current[0] += timedelta(minutes=10)
        result = retry_daily_transport(operation,reset=Mock(),sleep=sleep,now=lambda:current[0])
        self.assertEqual(result,'ok')
        self.assertEqual(operation.call_count,7)
        current[0] = datetime(2026,11,16,23,29,tzinfo=zone)
        operation = Mock(side_effect=ConnectionRefusedError())
        with self.assertRaisesRegex(RuntimeError,'window ended'):
            retry_daily_transport(operation,reset=Mock(),sleep=sleep,now=lambda:current[0])
        self.assertEqual(operation.call_count,1)

    def test_outage_retry_does_not_retry_authorization_or_stop(self):
        from datetime import datetime, timedelta, timezone
        from historical.hikyuu.ingest.daily_transport_retry import retry_daily_transport
        from historical.hikyuu.ingest.daily_run_result import transient_transport
        now = lambda: datetime(2026,11,16,16,0,tzinfo=timezone(timedelta(hours=8)))
        operation = Mock(side_effect=PermissionError('denied'))
        with self.assertRaises(PermissionError):
            retry_daily_transport(operation,reset=Mock(),sleep=lambda _:None,now=now)
        self.assertEqual(operation.call_count,1)
        operation = Mock()
        with self.assertRaisesRegex(ValueError,'STOP'):
            retry_daily_transport(operation,reset=Mock(),check=Mock(side_effect=ValueError('STOP')),now=now)
        operation.assert_not_called()
        NoValidConnectionsError = type('NoValidConnectionsError',(OSError,),{})
        error = NoValidConnectionsError()
        error.errors = {('127.0.0.1',22): ConnectionRefusedError()}
        self.assertTrue(transient_transport(error))
        SSHException = type('SSHException',(Exception,),{})
        self.assertTrue(transient_transport(SSHException('Server connection dropped')))
        self.assertFalse(transient_transport(SSHException('Authentication failed')))

    def test_windows_preflight_checks_real_dependencies_without_capture(self):
        from historical.hikyuu.ingest.run_daily_automatic_capture import check_environment
        api=Mock()
        xt=ModuleType('xtquant')
        xt.xtdata=api
        ssh,sftp=Mock(),Mock()
        config=SimpleNamespace(remote_root='/delivery/qmt_kline')
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp, ExitStack() as stack:
            stack.enter_context(patch.dict('sys.modules',{'xtquant':xt}))
            stack.enter_context(patch('historical.hikyuu.ingest.run_daily_automatic_capture.os',SimpleNamespace(name='nt')))
            stack.enter_context(patch('socket.gethostname',return_value='xuanling07'))
            verify=stack.enter_context(patch('historical.hikyuu.ingest.collect_terminal_sample.verify_connection'))
            stack.enter_context(patch('historical.hikyuu.ingest.history_worker_attestation.history_guard',return_value=nullcontext('FINISHED_LOCKED')))
            with redirect_stdout(io.StringIO()): check_environment(Path(tmp),config,Mock(return_value=(ssh,sftp)))
            verify.assert_called_once_with(api,Path(tmp).resolve())
            sftp.stat.assert_called_once_with('/delivery/hikyuu_market_daily_plans')
            api.download_history_data.assert_not_called()
            api.disconnect.assert_called_once()
            sftp.close.assert_called_once()
            ssh.close.assert_called_once()

    def test_definite_notification_failure_retries_but_timeout_does_not(self):
        summary = dict(phase='holdings', trade_day='2026-11-06', total=26, verified=26, review=0, missing=0)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            send = Mock(side_effect=[URLError(ConnectionRefusedError()), None])
            result = notify_once(tmp, summary, 'secret', send, sleep=lambda _:None)
            self.assertEqual((result['notification'], result['attempts']), ('SENT', 2))
            notify_once(tmp, summary, 'secret', send)
            self.assertEqual(send.call_count, 2)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            send = Mock(side_effect=TimeoutError())
            self.assertEqual(notify_once(tmp, summary, 'secret', send)['notification'], 'SEND_FAILED_OR_UNKNOWN')
            notify_once(tmp, summary, 'secret', send)
            self.assertEqual(send.call_count, 1)

    def test_notification_retry_is_bounded_and_recovery_sends_one_correction(self):
        summary = dict(phase='market', trade_day='2026-11-06', total=2, verified=1, review=0, missing=1)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            send = Mock(side_effect=URLError(ConnectionRefusedError()))
            notify_once(tmp, summary, 'secret', send, sleep=lambda _:None)
            notify_once(tmp, summary, 'secret', send, sleep=lambda _:None)
            self.assertEqual(send.call_count, 3)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            send = Mock()
            notify_once(tmp, summary, 'secret', send)
            for _ in range(2):
                notify_once(tmp, dict(summary, missing=0, verified=2), 'secret', send)
            self.assertEqual(send.call_count, 2)
            self.assertTrue((Path(tmp)/'market-recovery-notification.json').exists())

    def test_recovery_reports_partial_progress_then_final_without_repeating_either(self):
        summary = dict(phase='holdings', trade_day='2026-11-06', total=26,
                       verified=0, review=0, missing=26)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            send = Mock()
            notify_once(tmp, summary, 'secret', send)
            partial = dict(summary, verified=10, review=1, missing=15,
                           reference_status='REFERENCE_RUN_FAILED')
            complete = dict(partial, verified=25, review=1, missing=0)
            for _ in range(2): notify_once(tmp, partial, 'secret', send)
            for _ in range(2): notify_once(tmp, complete, 'secret', send)
            self.assertEqual(send.call_count, 3)
            self.assertIn('已入库：未知（完整回执统计不可用）', send.call_args_list[1].args[1])
            self.assertIn('未收到回执 15', send.call_args_list[1].args[1])
            self.assertIn('未收到回执 0', send.call_args_list[2].args[1])
            self.assertIn('REFERENCE_RUN_FAILED', send.call_args_list[2].args[1])

    def test_transport_retry_does_not_retry_identity_errors_and_obeys_stop(self):
        operation = Mock(side_effect=[ConnectionResetError(), 'ok'])
        self.assertEqual(retry_transport(operation, reset=Mock(), sleep=lambda _:None), 'ok')
        operation = Mock(side_effect=ValueError('identity differs'))
        with self.assertRaises(ValueError): retry_transport(operation, reset=Mock())
        self.assertEqual(operation.call_count, 1)
        operation = Mock(side_effect=TimeoutError())
        with self.assertRaises(TimeoutError):
            retry_transport(operation, reset=Mock(), sleep=lambda _:None)
        self.assertEqual(operation.call_count, 3)
        operation = Mock()
        with self.assertRaises(ValueError):
            retry_transport(operation, reset=Mock(), check=Mock(side_effect=ValueError('STOP')))
        operation.assert_not_called()

    def test_stale_failure_marker_cannot_cancel_recovery(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp)
            old=root/'holdings-finished.json'
            old.write_text(json.dumps(dict(plan_sha256='a'*64, trade_day='2026-11-06', phase='holdings', exit_code=2)))
            now=time.time()
            os.utime(old,(now-100,now-100))
            self.assertIsNone(phase_result(root,'holdings','a'*64,'2026-11-06',now-50))
            new=root/('holdings-finished-'+'b'*32+'.json')
            new.write_text(json.dumps(dict(plan_sha256='a'*64,trade_day='2026-11-06',phase='holdings',exit_code=0)))
            os.utime(new,(now-10,now-10))
            self.assertEqual(phase_result(root,'holdings','a'*64,'2026-11-06',now-50)['exit_code'],0)

    def test_server_incomplete_then_recovered_preserves_receipts_and_exits_honestly(self):
        from historical.hikyuu.ingest import run_daily_automatic_server as module
        from historical.hikyuu.ingest import run_daily_market_delivery as delivery
        import hikyuu_daily_wecom
        sha='a'*64
        day='2026-11-06'
        plan=dict(trade_day=day,holdings=['600519.SH'],securities=[dict(symbol='600519.SH'),dict(symbol='000001.SH')])
        entries={'a':dict(code='600519.SH',status='SYMBOL_VERIFIED')}
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp)
            (root/('reference_'+day+'.json')).write_text(json.dumps(dict(plan_sha256=sha)))
            (root/('plan_'+sha+'.json')).write_text('{}')
            (root/('calendar_'+'b'*64+'.json')).write_text(json.dumps(dict(plan_sha256=sha,trade_day=day)))
            signal = root/'automatic'/day
            signal.mkdir(parents=True)
            (signal/'reference-signal.json').write_text(json.dumps(dict(
                schema='daily-reference-signal-v1', trade_day=day, plan_sha256=sha,
                reference_at_plan='REFERENCE_RUN_FINISHED')))
            reader=SimpleNamespace(entries=entries,refresh=Mock())
            worker=Mock()
            worker.poll.return_value=None
            with ExitStack() as stack:
                patches=[patch.dict('sys.modules',{'fcntl':SimpleNamespace(flock=lambda *a:None,LOCK_EX=1,LOCK_NB=2)}),
                         patch.object(module,'os',SimpleNamespace(name='posix',geteuid=lambda:0)),
                         patch.object(module,'today',return_value=datetime(2026,11,6,16,tzinfo=ZONE)),
                         patch.object(module.signal,'signal'),patch.object(module,'STOP',False),
                         patch.object(delivery,'PLAN_ROOT',root),patch.object(delivery,'CALENDAR_ROOT',root),
                         patch.object(delivery,'RUN_ROOT',root),patch.object(delivery,'CONTROL',root),
                         patch.object(module,'load_plan',return_value=plan),patch.object(module,'load_calendar',return_value={}),
                         patch.object(module,'calendar_status',return_value='OPEN'),
                         patch.object(module,'wait_for_reference',return_value='REFERENCE_RUN_FINISHED'),
                         patch.object(module,'retire_previous_receivers'),patch.object(module,'SnapshotReader',return_value=reader),
                         patch.object(module.subprocess,'Popen',return_value=worker),
                         patch.object(hikyuu_daily_wecom,'credential_webhook',return_value='secret'),
                         patch.object(hikyuu_daily_wecom,'send_wecom'),
                         patch.object(module,'phase_result',return_value=dict(exit_code=2)),
                         patch('sys.argv',['auto','--launcher',str(root/'run.py')])]
                for item in patches: stack.enter_context(item)
                with redirect_stdout(io.StringIO()):
                    self.assertEqual(module.main(),2)
                    report=root/'automatic'/day
                    self.assertFalse((report/'finished.json').exists())
                    self.assertEqual(json.loads((report/'result.json').read_bytes())['missing'],1)
                    entries['b']=dict(code='000001.SH',status='SYMBOL_VERIFIED')
                    self.assertEqual(module.main(),0)
                    self.assertEqual(json.loads((report/'finished.json').read_bytes())['status'],'VERIFIED')
                    self.assertEqual(module.main(),0)
                self.assertEqual(module.subprocess.Popen.call_count,2)


if __name__ == '__main__':
    unittest.main()
