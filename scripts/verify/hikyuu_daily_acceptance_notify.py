"""Reverify the accepted Hikyuu daily release and send one test WeCom message."""
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
MIGRATION_ROOT = REPOSITORY_ROOT / 'historical/hikyuu/migration'
sys.path.insert(0, str(MIGRATION_ROOT))

from audit_hikyuu_daily_release import (  # noqa: E402
    accepted_daily_release, verify_daily_targets)
from hikyuu_daily_incremental import (  # noqa: E402
    auth_and_db, client_verify, enabled_periods, load_registry)
from hikyuu_daily_wecom import (  # noqa: E402
    SUCCESS_STATUS, message_for, send_wecom)
from import_first_daily_batch import durable_json  # noqa: E402
from prepare_hikyuu_daily_incremental import metadata_checks  # noqa: E402
from test_qmt_isolated import BASE  # noqa: E402


CONTROL = BASE / 'daily_incremental/acceptance-tests'
MARKER = Path('/etc/data-platform/hikyuu/daily-incremental-enabled')
INSTALLED_SERVICE = Path(
    '/etc/systemd/system/hikyuu-daily-incremental.service')
PROTECTED_PATHS = (
    'historical/hikyuu/migration', 'deploy/historical/hikyuu/linux')
WEBHOOK_PATTERN = re.compile(
    r'^https://qyapi\.weixin\.qq\.com/cgi-bin/webhook/send\?key=\S+$')


def command_output(args):
    return subprocess.check_output(args, text=True).strip()


def effective_uid():
    getter = getattr(os, 'geteuid', None)
    return getter() if getter else -1


def authorized_operator():
    return (os.name == 'posix' and effective_uid() == 0
            and os.environ.get('SUDO_USER') == 'chenhao')


def verify_activated_installation(command=command_output):
    marker_stat = MARKER.stat()
    if (MARKER.is_symlink() or not stat.S_ISREG(marker_stat.st_mode)
            or marker_stat.st_uid != 0 or marker_stat.st_gid != 0
            or stat.S_IMODE(marker_stat.st_mode) != 0o644):
        raise ValueError('Hikyuu activation marker is unsafe')
    expected = MARKER.read_text(encoding='utf-8').strip()
    if not re.fullmatch(r'[0-9a-f]{40}', expected):
        raise ValueError('Hikyuu activation marker is invalid')
    actual = command([
        'git', '-c', 'safe.directory=' + str(REPOSITORY_ROOT),
        '-C', str(REPOSITORY_ROOT), 'rev-parse', 'HEAD'])
    subprocess.check_call([
        'git', '-c', 'safe.directory=' + str(REPOSITORY_ROOT),
        '-C', str(REPOSITORY_ROOT), 'merge-base', '--is-ancestor',
        expected, actual])
    subprocess.check_call([
        'git', '-c', 'safe.directory=' + str(REPOSITORY_ROOT),
        '-C', str(REPOSITORY_ROOT), 'diff', '--quiet', expected, '--',
        *PROTECTED_PATHS])
    if (command(['systemctl', 'is-enabled',
                 'hikyuu-daily-incremental.timer']) != 'enabled'
            or command(['systemctl', 'is-active',
                        'hikyuu-daily-incremental.timer']) != 'active'):
        raise ValueError('Hikyuu daily timer is not enabled and active')
    return expected


def installed_webhook(service_path=INSTALLED_SERVICE, stat_reader=None,
                      path_factory=Path):
    service_path = Path(service_path)
    stat_reader = (lambda path: path.stat()) if stat_reader is None else stat_reader
    service_stat = stat_reader(service_path)
    if (service_path.is_symlink() or not stat.S_ISREG(service_stat.st_mode)
            or service_stat.st_uid != 0 or service_stat.st_gid != 0
            or stat.S_IMODE(service_stat.st_mode) != 0o644):
        raise ValueError('Installed Hikyuu service ownership is invalid')
    prefix = 'LoadCredential=wecom_webhook:'
    paths = [line[len(prefix):] for line in
             service_path.read_text(encoding='utf-8').splitlines()
             if line.startswith(prefix)]
    if len(paths) != 1 or not re.fullmatch(r'/[A-Za-z0-9._/-]+', paths[0]):
        raise ValueError('Installed Hikyuu WeCom credential is invalid')
    path = path_factory(paths[0])
    value_stat = stat_reader(path)
    if (path.is_symlink() or not stat.S_ISREG(value_stat.st_mode)
            or value_stat.st_uid != 0 or value_stat.st_gid != 0
            or stat.S_IMODE(value_stat.st_mode) != 0o600
            or value_stat.st_size <= 0 or value_stat.st_size > 4096):
        raise ValueError('Installed Hikyuu WeCom credential is unsafe')
    value = path.read_text(encoding='utf-8').strip()
    if not WEBHOOK_PATTERN.fullmatch(value):
        raise ValueError('Installed Hikyuu WeCom endpoint is invalid')
    return value


def notification_report(release, verified):
    inserted = sum(int(item['publish_report']['inserted_steps'])
                   for item in release['releases'])
    reused = sum(int(item['publish_report']['reused_steps'])
                 for item in release['releases'])
    periods = {
        name: {
            'stock_rows': detail['stock_rows'],
            'index_rows': detail['index_rows'],
        }
        for name, detail in release['totals'].items()
    }
    return {
        'status': SUCCESS_STATUS,
        'production_writes': False,
        'accepted_dates': release['dates'],
        'periods': periods,
        'completed_steps': verified['verified_steps'],
        'inserted_steps': inserted,
        'reused_steps': reused,
        'market_last_date': verified['market_last_date'],
    }


def test_message(report):
    lines = message_for(report).splitlines()
    lines[0] = '【Hikyuu 日增｜测试通知】'
    lines.insert(1, '说明：正式通知格式测试；本次未写数据库')
    return '\n'.join(lines)


def console(report):
    fields = (
        'status', 'production_writes', 'accepted_through', 'accepted_date_count',
        'verified_steps', 'periods', 'metadata_ready', 'client_sample_rows',
        'market_last_date',
        'wecom_notification', 'report_directory', 'error_stage', 'error_type')
    print(json.dumps({name: report[name] for name in fields if name in report},
                     ensure_ascii=False, indent=2), flush=True)


def run(sender=send_wecom):
    if not authorized_operator():
        raise ValueError('Run with sudo from the chenhao login')
    verify_activated_installation()
    CONTROL.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=CONTROL))
    os.chmod(output, 0o755)
    report = {
        'status': 'STARTED', 'production_writes': False,
        'report_directory': str(output),
    }
    durable_json(output / 'report.json', report)
    stage = 'daily_release_verification'
    try:
        auth, db = auth_and_db()
        release = accepted_daily_release()
        verified = verify_daily_targets(db, release)
        latest = verified['through']
        stage = 'daily_metadata_verification'
        metadata_output = output / 'metadata'
        metadata_output.mkdir()
        metadata = metadata_checks(db, metadata_output)
        if metadata.get('ready') is not True:
            raise ValueError('Daily metadata verification is not ready')
        stage = 'hikyuu_client_verification'
        sample_rows = client_verify(
            db, auth, output, enabled_periods(load_registry()), latest)
        notify_report = notification_report(release, verified)
        report.update(
            accepted_through=latest,
            accepted_date_count=verified['dates'],
            verified_steps=verified['verified_steps'],
            periods=notify_report['periods'],
            metadata_ready=True,
            client_sample_rows=sample_rows,
            market_last_date=verified['market_last_date'])
        stage = 'wecom_test_notification'
        sender(installed_webhook(), test_message(notify_report))
        report.update(
            status='HIKYUU_DAILY_ACCEPTANCE_REVERIFIED_AND_TEST_NOTIFICATION_SENT',
            wecom_notification='SENT')
        return report
    except Exception as exc:
        report.update(
            status='HIKYUU_DAILY_ACCEPTANCE_OR_NOTIFICATION_STOPPED_NO_WRITES',
            error_stage=stage, error_type=type(exc).__name__)
        return report
    finally:
        durable_json(output / 'report.json', report)
        console(report)


def main():
    try:
        report = run()
    except Exception as exc:
        report = {
            'status': 'HIKYUU_DAILY_ACCEPTANCE_OR_NOTIFICATION_STOPPED_NO_WRITES',
            'production_writes': False,
            'error_stage': 'startup_validation',
            'error_type': type(exc).__name__,
        }
        console(report)
    return 0 if report['status'].endswith('_SENT') else 1


if __name__ == '__main__':
    raise SystemExit(main())
