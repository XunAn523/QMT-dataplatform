"""Checks for the read-only systemd namespace acceptance probe."""
import json
from contextlib import redirect_stdout
import io
from pathlib import Path
import subprocess
import sys
import tempfile
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import hikyuu_daily_service_auth as target


class HikyuuDailyServiceAuthTests(unittest.TestCase):
    def setUp(self):
        paths = patch.object(target, 'check_sdk_paths')
        paths.start()
        self.addCleanup(paths.stop)

    def success_report(self):
        return dict(status=target.SUCCESS, production_writes=False,
                    official_sdk_import='VERIFIED', client_sample_rows=60,
                    market_last_date={market: 20261016
                                      for market in ('BJ', 'SH', 'SZ')})

    def test_probe_uses_candidate_service_sandbox_and_checks_both_sdk_accounts(self):
        report = self.success_report()
        result = subprocess.CompletedProcess([], 0, json.dumps(report), '')
        with patch.object(target.subprocess, 'run', return_value=result) as run:
            self.assertEqual(target.verify(), report)
        command = run.call_args.args[0]
        for value in ('--wait', '--pipe', '--collect', '--property=PrivateTmp=true',
                      '--property=ProtectSystem=strict',
                      '--property=ProtectHome=read-only',
                      '--property=LoadCredential=namespace_check:/etc/hostname'):
            self.assertIn(value, command)
        self.assertIn('market_watermark(db)', command[-1])
        self.assertIn('client_verify(db, auth, output,', command[-1])
        self.assertIn(repr(target.SDK_IMPORTS), command[-1])
        self.assertIn('--property=ReadWritePaths='
                      + target.sandbox_properties()['ReadWritePaths'], command)
        self.assertNotIn('--execute', command)
        compile(command[-1], '<auth-worker>', 'exec')

    def test_auth_alone_cannot_pass_runtime_acceptance(self):
        report = self.success_report()
        for missing in ('official_sdk_import', 'client_sample_rows'):
            incomplete = {key: value for key, value in report.items()
                          if key != missing}
            result = subprocess.CompletedProcess([], 0, json.dumps(incomplete), '')
            with self.subTest(missing=missing), patch.object(
                    target.subprocess, 'run', return_value=result):
                with self.assertRaisesRegex(ValueError, 'verification is incomplete'):
                    target.verify()

    def execute_worker(self, sdk_returncode, client_error=None, fund=False, fund_error=None):
        result = subprocess.CompletedProcess([], 0, json.dumps(self.success_report()), '')
        with patch.object(target.subprocess, 'run', return_value=result) as run:
            target.verify()
        source = run.call_args.args[0][-1]
        daily = ModuleType('hikyuu_daily_incremental')
        daily.auth_and_db = Mock(return_value=({'pwd': 'fixture-password'}, object()))
        daily.client_verify = Mock(return_value=60, side_effect=client_error)
        daily.load_registry = Mock(return_value={})
        daily.enabled_periods = Mock(return_value=list(range(10)))
        auth = ModuleType('hikyuu_clickhouse_auth')
        auth.CONFIG = Path('/not-a-real-credential.json')
        prepare = ModuleType('prepare_hikyuu_daily_incremental')
        prepare.market_watermark = Mock(return_value=({'BJ': 20261016}, None))
        funds = ModuleType('hikyuu_fund_daily')
        funds.accepted = Mock(return_value={'through':'2026-10-20'})
        funds.metadata = Mock(side_effect=fund_error)
        funds.fund_schema = Mock()
        funds.assert_clear = Mock()
        release = ModuleType('hikyuu_fund_release')
        release.load_fund_release = Mock(return_value={'accepted':True} if fund else None)
        modules = {module.__name__: module for module in (daily, auth, prepare, funds, release)}
        captured = io.StringIO()
        sdk = subprocess.CompletedProcess([], sdk_returncode, '',
                                         'Read-only file system fixture-password')
        with tempfile.TemporaryDirectory() as directory:
            daily.CONTROL = Path(directory)
            with patch.dict(sys.modules, modules), redirect_stdout(captured), patch.object(
                    target.subprocess, 'run', return_value=sdk):
                try:
                    exec(compile(source, '<runtime-worker>', 'exec'), {})
                except SystemExit as exc:
                    self.assertEqual(exc.code, 1)
            report = json.loads(captured.getvalue())
            log = next(Path(directory).rglob('official-sdk.log')).read_text()
            self.assertNotIn('fixture-password', log)
        return report, daily.client_verify

    def test_readonly_sdk_import_failure_is_caught_before_client_read(self):
        report, client = self.execute_worker(sdk_returncode=1)
        self.assertEqual(report['status'], target.STOPPED)
        self.assertFalse(report['production_writes'])
        self.assertEqual(report['check'], 'official_sdk_import')
        client.assert_not_called()

    def test_licensed_account_failure_also_stops_readonly_acceptance(self):
        report, client = self.execute_worker(0, OSError('Read-only file system'))
        self.assertEqual(report['status'], target.STOPPED)
        self.assertEqual(report['check'], 'licensed_client_read')
        self.assertFalse(report['production_writes'])
        client.assert_called_once()

    def test_worker_checks_ten_periods_without_calling_a_publisher(self):
        report, client = self.execute_worker(0)
        self.assertEqual(report['status'], target.SUCCESS)
        self.assertEqual(report['client_sample_rows'], 60)
        self.assertFalse(report['production_writes'])
        self.assertEqual(len(client.call_args.args[3]), 10)

    def test_worker_validates_fund_baseline_inside_the_same_readonly_sandbox(self):
        report,_ = self.execute_worker(0,fund=True)
        self.assertEqual(report['status'],target.SUCCESS)
        self.assertEqual(report['fund_daily_baseline'],'2026-10-20')
        self.assertFalse(report['production_writes'])

    def test_fund_baseline_failure_is_not_misreported_as_a_stock_client_error(self):
        report,_ = self.execute_worker(0,fund=True,fund_error=ValueError('identity changed'))
        self.assertEqual(report['status'],target.STOPPED)
        self.assertEqual(report['check'],'fund_daily_baseline')
        self.assertFalse(report['production_writes'])

    def test_failed_auth_stops_instead_of_reporting_success(self):
        report = dict(status=target.STOPPED, production_writes=False,
                      error_type='HTTPError', http_status=401)
        result = subprocess.CompletedProcess([], 1, json.dumps(report), 'ignored')
        with patch.object(target.subprocess, 'run', return_value=result):
            with self.assertRaisesRegex(ValueError, 'HTTPError HTTP=401'):
                target.verify()

    def test_unparseable_systemd_failure_does_not_echo_captured_output(self):
        result = subprocess.CompletedProcess([], 1, 'sensitive-output',
                                             'sensitive-error')
        with patch.object(target.subprocess, 'run', return_value=result):
            with self.assertRaisesRegex(ValueError, '^Isolated systemd auth check '
                                        'returned no JSON report$'):
                target.verify()


class SDKRuntimePathTests(unittest.TestCase):
    def test_sdk_home_paths_must_exist_and_be_explicitly_allowlisted(self):
        with tempfile.TemporaryDirectory() as directory:
            accounts = {name: Path(directory) / name for name in ('root', 'xuanling')}
            paths = [account / '.hikyuu' for account in accounts.values()]
            for path in paths:
                path.mkdir(parents=True)
            pwd = SimpleNamespace(getpwnam=lambda name: SimpleNamespace(
                pw_dir=str(accounts[name])))
            properties = {'ReadWritePaths': ' '.join(map(str, paths))}
            with patch.dict(sys.modules, {'pwd': pwd}):
                target.check_sdk_paths(properties)
                with self.assertRaisesRegex(ValueError, 'not writable'):
                    target.check_sdk_paths({'ReadWritePaths': str(paths[0])})
                paths[1].rmdir()
                with self.assertRaisesRegex(ValueError, 'directory is missing'):
                    target.check_sdk_paths(properties)


if __name__ == '__main__':
    unittest.main()
