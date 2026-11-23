from pathlib import Path
from types import SimpleNamespace
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock
from unittest.mock import patch
import sys

from historical.hikyuu.ingest.older_sftp_retry import connect_with_retry


def ssh_error(name, message):
    error = type(name, (Exception,), {'__module__': 'paramiko.ssh_exception'})
    return error(message)


class OlderSftpRetryTests(unittest.TestCase):
    def test_banner_failure_retries_then_connects(self):
        connect = Mock(side_effect=[ssh_error('SSHException', 'Error reading SSH protocol banner'),
                                    ('ssh', 'sftp')])
        sleep, emit = Mock(), Mock()
        self.assertEqual(connect_with_retry('config', connect, sleep=sleep, emit=emit), ('ssh', 'sftp'))
        self.assertEqual(connect.call_count, 2)
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(emit.call_args.args[0]['status'], 'OLDER_SFTP_CONNECT_RETRY')

    def test_auth_hostkey_and_unknown_errors_are_not_retried(self):
        for name in ('AuthenticationException', 'BadHostKeyException', 'IncompatiblePeer'):
            with self.subTest(name=name):
                connect = Mock(side_effect=ssh_error(name, 'Error reading SSH protocol banner'))
                with self.assertRaises(Exception):
                    connect_with_retry('config', connect, sleep=Mock(), emit=Mock())
                self.assertEqual(connect.call_count, 1)

    def test_bounded_and_stoppable(self):
        connect = Mock(side_effect=ssh_error('SSHException', 'Error reading SSH protocol banner'))
        with self.assertRaises(Exception):
            connect_with_retry('config', connect, sleep=Mock(), emit=Mock())
        self.assertEqual(connect.call_count, 4)
        with TemporaryDirectory() as tmp:
            stop = Path(tmp) / 'STOP'
            stop.touch()
            connect.reset_mock()
            with self.assertRaisesRegex(RuntimeError, 'STOP'):
                connect_with_retry('config', connect, stop_file=stop, sleep=Mock(), emit=Mock())
            connect.assert_not_called()

    def test_historical_worker_uses_scoped_connector_and_restores_it(self):
        from historical.hikyuu.ingest import older_backfill_priority as priority
        from historical.qmt_kline.delivery import windows_daily_sftp_cli as cli
        original = cli.connect_sftp
        def job(*_args):
            self.assertIsNot(cli.connect_sftp, original)
            self.assertEqual(cli.connect_sftp('config'), ('ssh', 'sftp'))
            return dict(status='RUN_CAPTURED_CHUNKS_ACKED_COVERAGE_NOT_VERIFIED',
                        counts={'ACK_VERIFIED': 1}, cache_cleanup_counts={})
        with patch.object(priority, 'wait_for_daily'), patch.object(priority, 'symbol_job', side_effect=job), \
             patch.object(priority, 'connect_with_retry', return_value=('ssh', 'sftp')) as retry:
            priority.older_symbol_job({}, 'root', 'terminal', '600519.SH', [{'start':'20200101'}])
        retry.assert_called_once()
        self.assertIs(cli.connect_sftp, original)

    def test_failed_connection_closes_client_and_keeps_strict_host_key_policy(self):
        from historical.qmt_kline.delivery.windows_daily_sftp_cli import connect_sftp
        client=Mock()
        client.connect.side_effect=TimeoutError('timeout')
        policy=object()
        fake=SimpleNamespace(SSHClient=lambda:client, RejectPolicy=lambda:policy)
        config=SimpleNamespace(known_hosts=Path('known_hosts'),host='host',port=22,
                               username='user',password=None,private_key=None,
                               private_key_passphrase=None,use_agent=False)
        with patch.dict(sys.modules, {'paramiko':fake}):
            with self.assertRaises(TimeoutError): connect_sftp(config)
        client.close.assert_called_once()
        client.set_missing_host_key_policy.assert_called_once_with(policy)

    @unittest.skipUnless(sys.platform == 'win32', 'Windows-only launcher')
    def test_plan_hash_cli_stays_machine_readable_after_retry(self):
        from contextlib import redirect_stdout
        from io import StringIO
        from historical.hikyuu.ingest import run_older_market_backfill as runner
        from historical.qmt_kline.delivery import windows_daily_sftp_cli as cli
        client, sftp = Mock(), Mock()
        def retry(_config, _connect, **kwargs):
            kwargs['emit']({'status':'OLDER_SFTP_CONNECT_RETRY'})
            return client, sftp
        config=SimpleNamespace(remote_root='/data/qmt_kline')
        stream=StringIO()
        with patch.object(sys, 'argv', ['runner','--print-plan-sha']), \
             patch.object(runner.socket, 'gethostname', return_value='xuanling07'), \
             patch.object(cli, 'config_from_environment', return_value=config), \
             patch.object(runner, 'connect_with_retry', side_effect=retry), \
             patch.object(runner, 'load_reference', return_value='a'*64), \
             redirect_stdout(stream):
            runner.main()
        self.assertEqual(stream.getvalue().strip(), 'a'*64)
        client.close.assert_called_once()
        sftp.close.assert_called_once()


if __name__ == '__main__':
    unittest.main()
