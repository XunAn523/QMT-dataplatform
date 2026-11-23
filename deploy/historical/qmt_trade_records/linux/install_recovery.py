"""Explicit root deployment for the existing trade-record installation only."""
import argparse
import datetime
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path('/data/projects/test_home/data-platform')
CONFIG = Path('/data/projects/test_home/config/historical/qmt_trade_records/environment.env')
INCOMING = '/data/projects/test_home/deliveries/historical/qmt_trade_records'


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--confirm', choices=['DEPLOY_TRADE_RECORDS_RECOVERY'], required=True)
    parser.add_argument('--robot-source', type=Path, required=True)
    args = parser.parse_args()
    if os.geteuid() != 0:
        raise RuntimeError('root required')
    active = subprocess.check_output(['systemctl', 'show', 'qmt-trade-records.service', '-p', 'MainPID', '--value'], text=True).strip()
    if active != '0':
        raise RuntimeError('Importer running; refuse live replacement')
    units = Path('/etc/systemd/system')
    old = units / 'qmt-trade-records.service'
    if not old.is_file() or str(ROOT) not in old.read_text():
        raise RuntimeError('Unexpected current service')
    robot = Path('/etc/data-platform/historical/qmt_trade_records/wecom-webhook')
    source_robot = args.robot_source.resolve(strict=True)
    if not source_robot.is_file():
        raise RuntimeError('Robot source must be a file')
    if robot.exists() and robot.read_bytes() != source_robot.read_bytes():
        raise RuntimeError('Existing robot differs; no overwrite')
    robot.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if not robot.exists():
        # Cipher material stays on this host; never printed.
        shutil.copyfile(source_robot, robot)
    os.chmod(robot, 0o600)
    os.chown(robot, 0, 0)
    replacements = {'__SERVICE_USER__': 'xuanling', '__SERVICE_GROUP__': 'xuanling',
        '__REPOSITORY_ROOT__': str(ROOT), '__ENVIRONMENT_FILE__': str(CONFIG),
        '__RUNNER_PATH__': str(ROOT / 'deploy/historical/qmt_trade_records/linux/run_import_window.sh'),
        '__INCOMING_ROOT__': INCOMING,
        '__ACK_ROOT__': '/data/projects/test_home/acks/historical/qmt_trade_records',
        '__ACCOUNT_IDS__': '18886101811,18885365763,8885753611,8890018561',
        '__WECOM_FILE__': str(robot)}
    source = ROOT / 'deploy/historical/qmt_trade_records/linux'
    names = ['qmt-trade-records.service', 'qmt-trade-records-watchdog.service', 'qmt-trade-records-watchdog.timer']
    stamp = datetime.datetime.now().strftime('%Y%m%dT%H%M%S')
    with tempfile.TemporaryDirectory(prefix='trade-record-recovery-') as stage:
        for name in names:
            template = source / (name + '.in' if name.endswith('.service') else name)
            value = template.read_text()
            for key, replacement in replacements.items():
                value = value.replace(key, replacement)
            (Path(stage) / name).write_text(value)
        subprocess.run(['systemd-analyze', 'verify', *[str(Path(stage) / name) for name in names]], check=True)
        for name in names:
            target = units / name
            if target.exists():
                shutil.copy2(target, units / (name + '.pre-recovery-' + stamp))
            subprocess.run(['install', '-o', 'root', '-g', 'root', '-m', '0644', str(Path(stage) / name), str(target)], check=True)
    subprocess.run(['systemctl', 'daemon-reload'], check=True)
    subprocess.run(['systemctl', 'enable', '--now', 'qmt-trade-records-watchdog.timer'], check=True)
    print('RECOVERY_INSTALLED_WATCHDOG_ENABLED')


if __name__ == '__main__':
    main()
