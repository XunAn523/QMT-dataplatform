"""Create the requested personal server login without changing service users."""

import argparse
import grp
import json
import os
from pathlib import Path
import pwd
import shutil
import stat
import subprocess


USER = 'chenhao'
REPO = Path('/data/projects/test_home/data-platform')
ARTIFACTS = REPO / 'artifacts/historical/hikyuu/migration_20240307'


def run(*args):
    subprocess.run(args, check=True)


def account_exists():
    try:
        pwd.getpwnam(USER)
    except KeyError:
        return False
    return True


def preflight():
    if pwd.getpwuid(os.getuid()).pw_name != 'xuanling':
        raise ValueError('Run from the existing xuanling login')
    if account_exists():
        raise ValueError('chenhao already exists; inspect it before any change')
    if not {'sudo', 'xuanling'} <= {entry.gr_name for entry in grp.getgrall()}:
        raise ValueError('Expected sudo and xuanling groups are missing')
    if not shutil.which('setfacl'):
        raise ValueError('setfacl is required for scoped project access')
    info = REPO.stat()
    if not stat.S_ISDIR(info.st_mode) or pwd.getpwuid(info.st_uid).pw_name != 'xuanling':
        raise ValueError('Unexpected project owner or type')
    if not ARTIFACTS.is_dir():
        raise ValueError('Expected Hikyuu artifact directory is missing')
    if subprocess.run(['sudo', '-n', 'true'], capture_output=True).returncode:
        raise ValueError('Run sudo -v separately before execution')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true')
    args = parser.parse_args()
    preflight()
    result = {
        'status': 'PREPARED_NO_WRITES',
        'database_writes': False,
        'login': USER,
        'home': '/home/chenhao',
        'groups_to_add': ['sudo', 'xuanling'],
        'project_entry_acl': 'user:chenhao:rwx',
        'git_safe_directory': str(REPO),
        'service_users_changed': False,
        'password_action': 'Run sudo passwd chenhao interactively after creation; never paste the password',
    }
    if not args.execute:
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return
    stages = []
    try:
        run('sudo', '-n', 'useradd', '--create-home', '--user-group', '--shell', '/bin/bash',
            '--groups', 'sudo,xuanling', USER)
        stages.append('USER_CREATED')
        run('sudo', '-n', 'chmod', '700', '/home/chenhao')
        stages.append('PRIVATE_HOME_SET')
        run('sudo', '-n', 'setfacl', '-m', 'u:chenhao:rwx', str(REPO))
        stages.append('PROJECT_ENTRY_ACL_GRANTED')
        run('sudo', '-n', '-u', USER, '-H', 'git', 'config', '--global', '--add',
            'safe.directory', str(REPO))
        stages.append('GIT_SAFE_DIRECTORY_SET')
        run('sudo', '-n', '-u', USER, '-H', 'test', '-r',
            str(REPO / 'historical/hikyuu/migration/STATUS_20261015.md'))
        stages.append('PROJECT_READ_VERIFIED')
        run('sudo', '-n', '-u', USER, '-H', 'test', '-w', str(ARTIFACTS))
        stages.append('HIKYUU_ARTIFACT_WRITE_PERMISSION_VERIFIED')
        run('sudo', '-n', '-u', USER, '-H', 'git', '-C', str(REPO),
            'rev-parse', '--show-toplevel')
        stages.append('GIT_READ_VERIFIED')
        result.update(status='ACCOUNT_CREATED_PASSWORD_PENDING',
                      account_changes=True, stages=stages,
                      uid=pwd.getpwnam(USER).pw_uid)
        print(json.dumps(result, ensure_ascii=False, indent=2))
    except Exception as exc:
        result.update(status='ACCOUNT_SETUP_STOPPED_REQUIRES_REVIEW',
                      account_changes=bool(stages), stages=stages,
                      error=f'{type(exc).__name__}: {exc}')
        print(json.dumps(result, ensure_ascii=False, indent=2))
        raise


if __name__ == '__main__':
    main()
