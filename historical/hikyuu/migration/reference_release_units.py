"""Render a pinned reference service while preserving its existing hardening."""
import hashlib
import json
import re
from pathlib import Path


REPO = '/data/projects/test_home/data-platform'
PYTHON = REPO + '/artifacts/historical/hikyuu/migration_20240307/client_probe_v9g20tez/venv/bin/python'
OLD = REPO + '/deploy/historical/hikyuu/linux/hikyuu-daily-incremental.sh'


def render_unit(unit, commit, sdk):
    if not re.fullmatch(r'[0-9a-f]{40}', commit):
        raise ValueError('Invalid release identity')
    if not re.fullmatch(r'/opt/data-platform/hikyuu/reference_sdks/round2-[0-9a-f]{64}', sdk):
        raise ValueError('Invalid SDK identity')
    lines = unit.splitlines()
    if ([x.strip() for x in lines if x.strip().startswith('ExecStart=')] != ['ExecStart=' + OLD]
            or [x.strip() for x in lines if x.strip().startswith('ExecCondition=')] not in
            ([], ['ExecCondition=/usr/bin/test -x ' + OLD])
            or any(re.match(r'Exec(?:StartPre|StartPost|Stop|StopPost|Reload)=', x.strip()) for x in lines)
            or [x.strip() for x in lines if x.strip().startswith('Type=')] != ['Type=oneshot']):
        raise ValueError('Reference service does not match reviewed unit')
    launcher = '/opt/data-platform/hikyuu/daily_releases/' + commit + '/run.py'
    command = ('ExecStart=' + PYTHON + ' -u ' + launcher + ' run_hikyuu_reference_daily'
               + ' --execute --directory-round2 --directory-round2-sdk-root ' + sdk
               + ' --scoped-reference-updates')
    result = []
    for line in lines:
        if line.strip().startswith('ExecCondition='):
            continue
        result.append(command if line.strip().startswith('ExecStart=') else line)
    return '\n'.join(result) + '\n'


def render_upgrade_unit(unit, previous, commit, sdk):
    """Retarget a previously pinned service without weakening its protections."""
    if not re.fullmatch(r'[0-9a-f]{40}', previous) or previous == commit:
        raise ValueError('Invalid previous release identity')
    previous_unit = render_unit('Type=oneshot\nExecStart=' + OLD + '\n', previous, sdk)
    previous_exec = next(line for line in previous_unit.splitlines() if line.startswith('ExecStart='))
    lines = unit.splitlines()
    if [line.strip() for line in lines if line.strip().startswith('ExecStart=')] != [previous_exec]:
        raise ValueError('Reference service does not match previous release')
    template = '\n'.join('ExecStart=' + OLD if line.strip() == previous_exec else line for line in lines) + '\n'
    return render_unit(template, commit, sdk)


def render_config(commit, sdk, release):
    release = Path(release)
    if str(release) != '/opt/data-platform/hikyuu/daily_releases/' + commit:
        raise ValueError('Release location differs')
    # The caller stages and verifies the immutable archive before creating this
    # configuration; the coordinator verifies it against git at every run.
    return dict(schema='hikyuu-reference-release-v1', commit=commit,
                release_root=str(release), sdk_root=sdk,
                launcher_sha256=hashlib.sha256((release/'run.py').read_bytes()).hexdigest(),
                manifest_sha256=hashlib.sha256((release/'release.json').read_bytes()).hexdigest())


def prepare_upgrade(unit, old_config, previous, commit, release):
    """Build the new reference unit and configuration without changing either."""
    if not isinstance(old_config, dict) or old_config.get('schema') != 'hikyuu-reference-release-v1':
        raise ValueError('Unexpected reference configuration')
    if old_config.get('commit') != previous or old_config.get('release_root') != '/opt/data-platform/hikyuu/daily_releases/' + previous:
        raise ValueError('Reference configuration does not match previous release')
    for key in ('launcher_sha256', 'manifest_sha256'):
        if not isinstance(old_config.get(key), str) or not re.fullmatch(r'[0-9a-f]{64}', old_config[key]):
            raise ValueError('Invalid previous release hash')
    sdk = old_config.get('sdk_root')
    if not isinstance(sdk, str) or not re.fullmatch(r'/opt/data-platform/hikyuu/reference_sdks/round2-[0-9a-f]{64}', sdk):
        raise ValueError('Invalid SDK identity')
    return render_upgrade_unit(unit, previous, commit, sdk), render_config(commit, sdk, release)
