"""Resume today's market receiver once after Linux boots, if it is safe to start."""
import argparse
import os
from pathlib import Path
import subprocess
import sys
import time

from historical.hikyuu.ingest.daily_automation import today


def action(now, active, finished):
    if now.weekday() >= 5 or (now.hour, now.minute) < (15, 30) or (now.hour, now.minute) >= (23, 30):
        return 'OUTSIDE_SAME_DAY_WINDOW'
    if finished:
        return 'ALREADY_FINISHED'
    if active in ('active', 'activating'):
        return 'ALREADY_RUNNING'
    if active not in ('inactive', 'failed'):
        return 'STATE_UNCERTAIN'
    return 'CHECK_DEPENDENCIES'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--launcher', required=True, type=Path)
    args = parser.parse_args()
    if os.name != 'posix' or os.geteuid() != 0:
        raise RuntimeError('Linux root service required')
    first_day = today().date()
    root = Path('/data/projects/test_home/data-platform/artifacts/historical/hikyuu/migration_20240307/terminal-market-daily/automatic')
    while today().date() == first_day:
        now = today()
        state = subprocess.check_output(['systemctl','show','hikyuu-market-daily-auto.service',
                                         '-p','ActiveState','--value'],text=True).strip()
        result = action(now,state,(root/now.date().isoformat()/'finished.json').exists())
        if result != 'CHECK_DEPENDENCIES':
            print('REBOOT_RECOVERY_' + result, flush=True)
            return 0
        try:
            ready = subprocess.run([sys.executable,str(args.launcher),'run_daily_automatic_server',
                                    '--launcher',str(args.launcher),'--check-environment-only'],
                                   stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=90)
            dependencies_ready = ready.returncode == 0
        except subprocess.TimeoutExpired:
            dependencies_ready = False
        if dependencies_ready:
            # The persistent timer only covers a missed trigger.  A reference
            # run interrupted by reboot must be started again; its own durable
            # write journal continues to reject uncertain write outcomes.
            subprocess.run(['systemctl','start','--no-block','hikyuu-daily-incremental.service'],check=True)
            subprocess.run(['systemctl','start','--no-block','hikyuu-market-daily-auto.service'],check=True)
            print('REBOOT_RECOVERY_RECEIVER_REQUESTED',flush=True)
            return 0
        print('REBOOT_RECOVERY_WAITING_FOR_DEPENDENCIES',flush=True)
        time.sleep(30)
    print('REBOOT_RECOVERY_DAY_CHANGED',flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
