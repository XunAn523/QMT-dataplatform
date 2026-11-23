"""Static safety contract for the Hikyuu daily systemd deployment."""
from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[3]
LINUX = ROOT / 'deploy/historical/hikyuu/linux'


class HikyuuDailySystemdTests(unittest.TestCase):
    def text(self, name):
        return (LINUX / name).read_text(encoding='utf-8')

    def test_service_is_gated_locked_and_runs_the_reviewed_entrypoint(self):
        service = self.text('hikyuu-daily-incremental.service')
        runner = self.text('hikyuu-daily-incremental.sh')
        self.assertIn('ConditionPathExists=/etc/data-platform/hikyuu/', service)
        self.assertNotIn('ConditionPathIsExecutable', service)
        self.assertIn('ExecCondition=/usr/bin/test -x ', service)
        self.assertIn('ProtectSystem=strict', service)
        self.assertIn('ReadWritePaths=', service)
        self.assertIn(
            'LoadCredential=wecom_webhook:__WECOM_WEBHOOK_FILE__', service)
        self.assertIn('flock -n', runner)
        self.assertIn('merge-base', runner)
        self.assertIn('reviewed Hikyuu code or deployment files changed', runner)
        self.assertIn('exec "$python_path" -u "$runner" --execute', runner)
        self.assertNotIn('--source-probe', runner)
        self.assertNotIn('sleep "$wait_seconds"', runner)
        self.assertIn('run_hikyuu_reference_daily.py', runner)
        self.assertIn('TimeoutStartSec=infinity', service)
        self.assertNotIn('qmt-daily-pipeline.service', service)
        self.assertNotIn('git pull', runner)
        self.assertNotIn('factor_', service + runner)

    def test_sdk_logs_have_narrow_writable_home_exceptions(self):
        service = self.text('hikyuu-daily-incremental.service')
        self.assertIn('ProtectHome=read-only', service)
        writable = [path for line in service.splitlines()
                    if line.startswith('ReadWritePaths=')
                    for path in line.split('=', 1)[1].split()]
        self.assertIn('/root/.hikyuu', writable)
        self.assertIn('/home/xuanling/.hikyuu', writable)
        self.assertNotIn('/root', writable)
        self.assertNotIn('/home', writable)
        self.assertNotIn('/home/xuanling', writable)

    def test_active_daily_entrypoints_do_not_read_qmt_market_data(self):
        active = ''.join((ROOT / path).read_text(encoding='utf-8') for path in (
            'historical/hikyuu/migration/prepare_hikyuu_daily_incremental.py',
            'historical/hikyuu/migration/publish_hikyuu_daily_incremental.py',
            'historical/hikyuu/migration/run_hikyuu_daily_incremental.py',
            'historical/hikyuu/migration/hikyuu_clickhouse_auth.py',
            'deploy/historical/hikyuu/linux/hikyuu-daily-incremental.sh',
            'deploy/historical/hikyuu/linux/hikyuu-daily-incremental.service',
        ))
        self.assertNotIn('qmt_history_dev', active)
        self.assertNotIn('qmt-daily-pipeline.service', active)
        self.assertNotIn('qmt-kline-api.service', active)
        self.assertIn('connect_tdx', active)

    def test_installation_and_updates_require_independent_connection_config(self):
        for script in ('install-systemd.sh', 'activate-systemd.sh',
                       'update-active-systemd.sh'):
            with self.subTest(script=script):
                content = self.text(script)
                self.assertIn('/etc/data-platform/hikyuu/clickhouse.json', content)
                self.assertIn('! -L "$clickhouse_config"', content)
                self.assertIn('root:root:600', content)

    def test_timer_is_weekday_postclose_and_installer_cannot_activate_it(self):
        timer = self.text('hikyuu-daily-incremental.timer')
        installer = self.text('install-systemd.sh')
        self.assertIn('OnCalendar=Mon..Fri *-*-* 15:30:00 Asia/Shanghai', timer)
        self.assertIn('AccuracySec=1s', timer)
        self.assertNotIn('RandomizedDelaySec', timer)
        self.assertIn('Persistent=true', timer)
        self.assertIn('INSTALLED_DISABLED', installer)
        self.assertIn('"static"', installer)
        self.assertNotIn('systemctl enable', installer)
        self.assertNotIn('systemctl start', installer)
        self.assertIn('activation marker already exists', installer)
        self.assertIn('--wecom-credential', installer)
        self.assertIn('root:root:600', installer)
        self.assertIn('qyapi\\.weixin\\.qq\\.com', installer)
        self.assertIn('EXPLICIT_REVIEWED_CREDENTIAL', installer)
        self.assertNotIn('qmt-daily-pipeline.service', installer)
        self.assertIn('systemd-verify.log', installer)
        self.assertIn('cat "$verify_log" >&2', installer)

    def test_activation_requires_exact_commit_and_rolls_back_failed_enable(self):
        activation = self.text('activate-systemd.sh')
        self.assertIn('REVIEWED_FULL_COMMIT_SHA', activation)
        self.assertIn('merge-base', activation)
        self.assertIn('set -o noclobber', activation)
        self.assertIn('cmp -s', activation)
        self.assertIn('systemctl enable --now', activation)
        self.assertIn('systemctl disable --now', activation)
        self.assertIn('installed service must contain exactly one WeCom credential',
                      activation)
        self.assertIn('root:root:600', activation)
        self.assertIn('qyapi\\.weixin\\.qq\\.com', activation)

    def test_active_upgrade_preserves_notification_secret_and_timer(self):
        upgrade = self.text('update-active-systemd.sh')
        self.assertIn('REVIEWED_FULL_COMMIT_SHA', upgrade)
        self.assertIn('merge-base', upgrade)
        self.assertIn('old-service', upgrade)
        self.assertIn('old-marker', upgrade)
        self.assertIn('systemd-analyze verify', upgrade)
        self.assertIn('systemctl disable --now', upgrade)
        self.assertIn('systemctl enable --now', upgrade)
        self.assertIn('HIKYUU_REFERENCE_ONLY', upgrade)
        self.assertNotIn('qmt-daily-pipeline.service', upgrade)


if __name__ == '__main__':
    unittest.main()
