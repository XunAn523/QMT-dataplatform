"""Tests for the Hikyuu daily acceptance and notification helper."""
import importlib.util
from pathlib import Path
import stat
import tempfile
import unittest
from unittest import mock


SCRIPT = Path(__file__).with_name('hikyuu_daily_acceptance_notify.py')
SPEC = importlib.util.spec_from_file_location('hikyuu_acceptance_notify', SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class HikyuuDailyAcceptanceNotifyTests(unittest.TestCase):
    def release(self):
        return {
            'dates': ['2026-10-12', '2026-10-16'],
            'totals': {
                'DAY': {'stock_rows': 10, 'index_rows': 2},
                '1MIN': {'stock_rows': 20, 'index_rows': 3},
                '5MIN': {'stock_rows': 4, 'index_rows': 1},
            },
            'releases': [{
                'publish_report': {'inserted_steps': 5, 'reused_steps': 1},
            }],
        }

    def verified(self):
        return {
            'through': '2026-10-16', 'dates': 2, 'verified_steps': 6,
            'market_last_date': {
                'BJ': 20261016, 'SH': 20261016, 'SZ': 20261016},
        }

    def test_message_uses_production_shape_and_is_clearly_a_test(self):
        report = MODULE.notification_report(self.release(), self.verified())
        message = MODULE.test_message(report)
        self.assertIn('【Hikyuu 日增｜测试通知】', message)
        self.assertIn('本次未写数据库', message)
        self.assertIn('DAY：股票 10 / 指数 2', message)
        self.assertIn('步骤：完成 6 / 新增 5 / 复用 1', message)

    def test_installed_webhook_requires_one_root_owned_mode_600_file(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            credential = root / 'wecom'
            credential.write_text(
                'https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=test',
                encoding='utf-8')
            credential.chmod(0o600)
            service = root / 'hikyuu.service'
            service.write_text(
                'LoadCredential=wecom_webhook:/safe/wecom\n',
                encoding='utf-8')
            fake_credential_stat = credential.stat()
            fake_service_stat = service.stat()
            def stat_for(path):
                original = (fake_service_stat if path == service
                            else fake_credential_stat)
                values = list(original)
                values[4] = 0
                values[5] = 0
                mode = 0o600 if path == credential else 0o644
                values[0] = ((values[0] & ~0o777) | stat.S_IFREG | mode)
                return os_stat_result(values)
            self.assertEqual(MODULE.installed_webhook(
                service, stat_reader=stat_for,
                path_factory=lambda _value: credential),
                credential.read_text(encoding='utf-8'))

    def test_failure_is_redacted_and_does_not_send(self):
        sender = mock.Mock()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            output = Path(directory)
            with mock.patch.object(MODULE, 'authorized_operator',
                                   return_value=True), \
                    mock.patch.object(MODULE,
                                      'verify_activated_installation'), \
                    mock.patch.object(MODULE, 'CONTROL', output), \
                    mock.patch.object(MODULE, 'durable_json'), \
                    mock.patch.object(MODULE, 'auth_and_db',
                                      side_effect=RuntimeError('secret')), \
                    mock.patch.object(MODULE, 'console'):
                report = MODULE.run(sender=sender)
        self.assertEqual(report['production_writes'], False)
        self.assertEqual(report['error_type'], 'RuntimeError')
        self.assertNotIn('secret', str(report))
        sender.assert_not_called()

    def test_success_reverifies_data_before_sending(self):
        sent = []
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            output = Path(directory)
            with mock.patch.object(MODULE, 'authorized_operator',
                                   return_value=True), \
                    mock.patch.object(MODULE,
                                      'verify_activated_installation'), \
                    mock.patch.object(MODULE, 'CONTROL', output), \
                    mock.patch.object(MODULE, 'durable_json'), \
                    mock.patch.object(MODULE, 'auth_and_db',
                                      return_value=({'usr': 'x'}, object())), \
                    mock.patch.object(MODULE, 'accepted_daily_release',
                                      return_value=self.release()), \
                    mock.patch.object(MODULE, 'verify_daily_targets',
                                      return_value=self.verified()), \
                    mock.patch.object(MODULE, 'metadata_checks',
                                      return_value={'ready': True}), \
                    mock.patch.object(MODULE, 'load_registry', return_value={}), \
                    mock.patch.object(MODULE, 'enabled_periods',
                                      return_value=['periods']), \
                    mock.patch.object(MODULE, 'client_verify',
                                      return_value=867), \
                    mock.patch.object(MODULE, 'installed_webhook',
                                      return_value='https://safe'), \
                    mock.patch.object(MODULE, 'console'):
                report = MODULE.run(
                    sender=lambda url, message: sent.append((url, message)))
        self.assertEqual(
            report['status'],
            'HIKYUU_DAILY_ACCEPTANCE_REVERIFIED_AND_TEST_NOTIFICATION_SENT')
        self.assertEqual(report['metadata_ready'], True)
        self.assertEqual(report['client_sample_rows'], 867)
        self.assertEqual(len(sent), 1)
        self.assertIn('测试通知', sent[0][1])

    def test_notification_failure_keeps_verified_result(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            output = Path(directory)
            with mock.patch.object(MODULE, 'authorized_operator',
                                   return_value=True), \
                    mock.patch.object(MODULE,
                                      'verify_activated_installation'), \
                    mock.patch.object(MODULE, 'CONTROL', output), \
                    mock.patch.object(MODULE, 'durable_json'), \
                    mock.patch.object(MODULE, 'auth_and_db',
                                      return_value=({'usr': 'x'}, object())), \
                    mock.patch.object(MODULE, 'accepted_daily_release',
                                      return_value=self.release()), \
                    mock.patch.object(MODULE, 'verify_daily_targets',
                                      return_value=self.verified()), \
                    mock.patch.object(MODULE, 'metadata_checks',
                                      return_value={'ready': True}), \
                    mock.patch.object(MODULE, 'load_registry', return_value={}), \
                    mock.patch.object(MODULE, 'enabled_periods',
                                      return_value=['periods']), \
                    mock.patch.object(MODULE, 'client_verify',
                                      return_value=867), \
                    mock.patch.object(MODULE, 'installed_webhook',
                                      return_value='https://safe'), \
                    mock.patch.object(MODULE, 'console'):
                report = MODULE.run(
                    sender=mock.Mock(side_effect=TimeoutError('secret')))
        self.assertEqual(report['verified_steps'], 6)
        self.assertEqual(report['metadata_ready'], True)
        self.assertEqual(report['error_stage'], 'wecom_test_notification')
        self.assertEqual(report['error_type'], 'TimeoutError')
        self.assertNotIn('secret', str(report))


def os_stat_result(values):
    import os
    return os.stat_result(values)


if __name__ == '__main__':
    unittest.main()
