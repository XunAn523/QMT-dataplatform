"""Tests for concise, credential-safe Hikyuu daily WeCom notifications."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from hikyuu_daily_wecom import (
    credential_webhook, message_for, notify_result, send_wecom)


class FakeResponse:
    def __init__(self, value):
        self.value = value

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self):
        return json.dumps(self.value).encode('utf-8')


class HikyuuDailyWecomTests(unittest.TestCase):
    def success(self):
        return {
            'status': 'HIKYUU_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED',
            'production_writes': True,
            'accepted_dates': ['2026-10-19'],
            'periods': {
                'DAY': {'stock_rows': 10, 'index_rows': 2},
                '1MIN': {'stock_rows': 20, 'index_rows': 3},
                '5MIN': {'stock_rows': 4, 'index_rows': 1},
                '15MIN': {'stock_rows': 3, 'index_rows': 1},
                'MONTH': {'stock_rows': 0, 'index_rows': 0},
            },
            'completed_steps': 6, 'inserted_steps': 5, 'reused_steps': 1,
            'market_last_date': {'BJ': 20261019, 'SH': 20261019,
                                 'SZ': 20261019},
        }

    def test_reads_only_the_systemd_credential(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            path = Path(directory) / 'wecom_webhook'
            path.write_text(
                'https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=test\n',
                encoding='utf-8')
            self.assertEqual(credential_webhook(
                {'CREDENTIALS_DIRECTORY': directory}), path.read_text().strip())
        self.assertEqual(credential_webhook({}), '')

    def test_sender_rejects_non_wecom_endpoint_and_checks_response(self):
        with self.assertRaisesRegex(ValueError, 'invalid WeCom'):
            send_wecom('https://example.com/cgi-bin/webhook/send?key=x', 'x')
        with mock.patch('urllib.request.urlopen',
                        return_value=FakeResponse({'errcode': 0})) as opened:
            send_wecom(
                'https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=test',
                '完成')
        request = opened.call_args.args[0]
        self.assertEqual(opened.call_args.kwargs['timeout'], 3)
        self.assertIn('完成', request.data.decode('utf-8'))

    def test_success_notification_is_concise_and_contains_counts(self):
        sent = []
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            (Path(directory) / 'wecom_webhook').write_text(
                'https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=secret',
                encoding='utf-8')
            result = notify_result(
                self.success(), execute=True,
                environ={'CREDENTIALS_DIRECTORY': directory},
                sender=lambda url, text: sent.append((url, text)))
        self.assertEqual(result, {'wecom_notification': 'SENT'})
        self.assertEqual(len(sent), 1)
        self.assertIn('入库并精确核验完成', sent[0][1])
        self.assertIn('Hikyuu 官方采集链 / TDX（股票和指数）', sent[0][1])
        self.assertIn('DAY：股票 10 / 指数 2', sent[0][1])
        self.assertIn('15MIN：股票 3 / 指数 1', sent[0][1])
        self.assertNotIn('MONTH：', sent[0][1])
        self.assertNotIn('secret', sent[0][1])

    def test_metadata_only_success_is_not_silent(self):
        report = {
            'status': 'HIKYUU_DAILY_METADATA_PUBLISHED_AND_EXACTLY_VERIFIED',
            'production_writes': True,
            'reference_updates': {
                'weight_inserted_rows': 37, 'weight_updated_rows': 0,
                'finance_inserted_rows': 50, 'finance_updated_rows': 2,
            },
        }
        sent = []
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            (Path(directory) / 'wecom_webhook').write_text(
                'https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=secret',
                encoding='utf-8')
            result = notify_result(
                report, execute=True,
                environ={'CREDENTIALS_DIRECTORY': directory},
                sender=lambda url, text: sent.append(text))
        self.assertEqual(result, {'wecom_notification': 'SENT'})
        self.assertIn('基础资料更新并精确核验完成', sent[0])
        self.assertIn('权息 37 / 当前财务 52', sent[0])

    def test_native_clock_variant_is_visible_without_dumping_source_records(self):
        report = self.success()
        names = ('1MIN', '5MIN', '15MIN', '30MIN', '60MIN')
        for name in names:
            report['periods'].setdefault(name, {'stock_rows': 1, 'index_rows': 0})[
                'equity_clock_variant_sessions'] = 1
        message = message_for(report)
        for name in names:
            self.assertIn('TDX 时标差异：' + name + ' 股票 1 个证券日（原样保留）',
                          message)

    def test_prepare_failure_reports_known_write_state_and_stage(self):
        report = dict(status='HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',
                      production_writes=False, failed_stage='kline_prepare')
        message = message_for(report)
        self.assertIn('本次数据库写入：无', message)
        self.assertIn('失败阶段：K线数据准备，尚未发布行情', message)

    def test_kline_success_includes_reference_update_counts(self):
        report = self.success()
        report['reference_updates'] = {
            'weight_inserted_rows': 3, 'weight_updated_rows': 1,
            'finance_inserted_rows': 5, 'finance_updated_rows': 2,
        }
        message = message_for(report)
        self.assertIn('基础资料：权息 4 / 当前财务 7', message)

    def test_no_new_date_and_dry_run_are_silent(self):
        sender = mock.Mock()
        no_new = {'status':
                  'HIKYUU_DAILY_NO_NEW_KLINE_DATES_METADATA_VERIFIED_NO_WRITES'}
        self.assertEqual(notify_result(
            no_new, execute=True, environ={}, sender=sender), {})
        self.assertEqual(notify_result(
            self.success(), execute=False, environ={}, sender=sender), {})
        sender.assert_not_called()

    def test_review_notification_omits_arbitrary_error_text(self):
        report = {
            'status': 'HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',
            'production_writes': None,
            'error_type': 'RuntimeError',
            'error': 'secret query and webhook must not be sent',
            'report_directory': '/safe/report',
        }
        message = message_for(report)
        self.assertIn('需要人工复核', message)
        self.assertIn('RuntimeError', message)
        self.assertNotIn('secret query', message)

    def test_notification_failure_never_changes_business_status(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            (Path(directory) / 'wecom_webhook').write_text(
                'https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=secret',
                encoding='utf-8')
            result = notify_result(
                self.success(), execute=True,
                environ={'CREDENTIALS_DIRECTORY': directory},
                sender=mock.Mock(side_effect=TimeoutError('secret')))
        self.assertEqual(result, {
            'wecom_notification': 'FAILED',
            'wecom_notification_error_type': 'TimeoutError',
        })


if __name__ == '__main__':
    unittest.main()
