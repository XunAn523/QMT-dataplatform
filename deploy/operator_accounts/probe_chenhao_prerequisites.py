"""Read-only inventory before creating a separate Linux operator account."""

import grp
import json
import os
from pathlib import Path
import pwd
import shutil
import stat
import subprocess


PATHS = (
    '/data',
    '/data/projects',
    '/data/projects/test_home',
    '/data/projects/test_home/data-platform',
    '/data/projects/test_home/data-platform/.git',
    '/data/projects/test_home/data-platform/artifacts',
    '/data/projects/test_home/data-platform/artifacts/historical/hikyuu/migration_20240307',
    '/data/projects/test_home/state',
    '/data/projects/test_home/deliveries',
    '/home/xuanling',
    '/home/xuanling/.ssh',
)


def account(name):
    try:
        entry = pwd.getpwnam(name)
    except KeyError:
        return None
    groups = sorted(group.gr_name for group in grp.getgrall()
                    if name in group.gr_mem or group.gr_gid == entry.pw_gid)
    return {'uid': entry.pw_uid, 'gid': entry.pw_gid,
            'home': entry.pw_dir, 'shell': entry.pw_shell, 'groups': groups}


def path_state(name):
    path = Path(name)
    try:
        info = path.stat()
    except FileNotFoundError:
        return {'path': name, 'exists': False}
    return {'path': name, 'exists': True,
            'type': 'directory' if path.is_dir() else 'file',
            'mode': oct(stat.S_IMODE(info.st_mode)),
            'owner': pwd.getpwuid(info.st_uid).pw_name,
            'group': grp.getgrgid(info.st_gid).gr_name}


def main():
    sudo = subprocess.run(['sudo', '-n', 'true'], capture_output=True)
    if sudo.returncode:
        raise SystemExit('Run sudo -v separately, then retry this read-only probe.')
    acl = {}
    if shutil.which('getfacl'):
        for name in PATHS[2:8]:
            if not Path(name).exists():
                continue
            result = subprocess.run(['getfacl', '-cp', name], capture_output=True, text=True)
            if result.returncode == 0:
                acl[name] = result.stdout.strip().splitlines()
    service = subprocess.run(
        ['systemctl', 'show', 'qmt-kline-api.service',
         '--property=User,Group,MainPID,ActiveState'],
        capture_output=True, text=True)
    print(json.dumps({
        'status': 'OPERATOR_ACCOUNT_PREFLIGHT_NO_WRITES',
        'production_writes': False,
        'current_login': pwd.getpwuid(os.getuid()).pw_name,
        'accounts': {'xuanling': account('xuanling'), 'chenhao': account('chenhao')},
        'paths': [path_state(name) for name in PATHS],
        'acls': acl,
        'api_service': service.stdout.strip().splitlines() if service.returncode == 0 else None,
        'sudo_works_for_current_login': True,
    }, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
