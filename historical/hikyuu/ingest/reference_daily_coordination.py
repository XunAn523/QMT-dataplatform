"""Coordinate with the independently deployed reference-only daily service.

The known deployment is pinned to the reviewed server evidence. A changed unit,
source or activation commit is not assumed to remain free of K-line writes.
No command here starts, stops, enables or changes the reference service.
"""
import hashlib
import io
import json
import re
import stat
import subprocess
import time
from pathlib import Path, PurePosixPath
import zipfile

from historical.hikyuu.ingest.daily_automation import ZONE, today

REPO = Path('/data/projects/test_home/data-platform')
MARKER = Path('/etc/data-platform/hikyuu/daily-incremental-enabled')
REVIEW_CONFIG = Path('/etc/data-platform/hikyuu/reference-reviewed-config.json')
RELEASE_BASE = Path('/opt/data-platform/hikyuu/daily_releases')
SDK_BASE = Path('/opt/data-platform/hikyuu/reference_sdks')
REFERENCE_PYTHON = REPO / 'artifacts/historical/hikyuu/migration_20240307/client_probe_v9g20tez/venv/bin/python'
LEGACY_SERVICE = 'hikyuu-daily-incremental.service'
LEGACY_TIMER = 'hikyuu-daily-incremental.timer'
REVIEWED_COMMIT = 'b0ce0522501af1dbd578b61245a5dfb51f499da2'
REVIEWED_FILES = {
    'deploy/historical/hikyuu/linux/hikyuu-daily-incremental.sh':
        'd54fcd20782dc51ad12a9efade2fd8ff1ad510704441a45576cd7d14f8571945',
    'historical/hikyuu/migration/run_hikyuu_reference_daily.py':
        'd9a3eb028937e8cd35db5c866862a66cb9b4c563f0fbfbd00b47f5cf6a92ab0d',
}


class ReferenceCoordinationError(RuntimeError):
    """Static, non-secret reason for failing closed."""


def _reviewed_config(commit):
    """Load an explicitly installed root-owned review for a newer release."""
    if commit == REVIEWED_COMMIT:
        return REVIEWED_FILES
    path = REVIEW_CONFIG
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 16384:
        raise ReferenceCoordinationError('REFERENCE_REVIEW_CONFIG_MISSING')
    info = path.stat()
    if info.st_uid != 0 or info.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
        raise ReferenceCoordinationError('REFERENCE_REVIEW_CONFIG_PERMISSIONS')
    try:
        value = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        raise ReferenceCoordinationError('REFERENCE_REVIEW_CONFIG_INVALID') from None
    files = value.get('files') if isinstance(value, dict) else None
    if (isinstance(value, dict) and value.get('schema') == 'hikyuu-reference-release-v1'
            and value.get('commit') == commit):
        return {'__isolated_release__': value}
    if (not isinstance(value, dict) or value.get('schema') != 'hikyuu-reference-review-v1'
            or value.get('commit') != commit or not isinstance(files, dict)
            or set(files) != set(REVIEWED_FILES)
            or any(not isinstance(item, str) or not re.fullmatch(r'[0-9a-f]{64}', item)
                   for item in files.values())):
        raise ReferenceCoordinationError('REFERENCE_REVIEW_CONFIG_INVALID')
    git = ['git', '-c', 'safe.directory=' + str(REPO), '-C', str(REPO)]
    for relative, expected in files.items():
        source = _run(git + ['show', commit + ':' + relative])
        if (source.returncode or hashlib.sha256(
                source.stdout.encode('utf-8').replace(b'\r\n', b'\n')).hexdigest() != expected):
            raise ReferenceCoordinationError('REFERENCE_REVIEW_COMMIT_MISMATCH')
    return files


def _protected(path):
    if path.is_symlink() or not path.exists():
        return False
    info = path.stat()
    return info.st_uid == 0 and not info.st_mode & (stat.S_IWGRP | stat.S_IWOTH)


def _archive_hashes(commit):
    git = ['git', '-c', 'safe.directory=' + str(REPO), '-C', str(REPO)]
    result = subprocess.run(git + ['archive', '--format=zip', commit, '--',
                            'historical/__init__.py', 'historical/hikyuu', 'historical/qmt_kline'],
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=60)
    if result.returncode:
        raise ReferenceCoordinationError('REFERENCE_RELEASE_ARCHIVE_UNAVAILABLE')
    hashes = {}
    try:
        with zipfile.ZipFile(io.BytesIO(result.stdout)) as archive:
            for item in archive.infolist():
                if item.is_dir():
                    continue
                path = PurePosixPath(item.filename)
                if (path.is_absolute() or '..' in path.parts or '\\' in item.filename
                        or ':' in item.filename or (item.external_attr >> 16) & 0o170000 == 0o120000):
                    raise ValueError('unsafe archive')
                hashes[item.filename] = hashlib.sha256(archive.read(item)).hexdigest()
    except (ValueError, OSError, zipfile.BadZipFile):
        raise ReferenceCoordinationError('REFERENCE_RELEASE_ARCHIVE_INVALID') from None
    return hashes


def _verify_isolated_release(value, commit):
    root = RELEASE_BASE / commit
    sdk = value.get('sdk_root')
    if (value.get('release_root') != str(root) or not isinstance(sdk, str)
            or not re.fullmatch(re.escape(str(SDK_BASE)) + r'/round2-[0-9a-f]{64}', sdk)
            or any(not isinstance(value.get(key), str)
                   or not re.fullmatch(r'[0-9a-f]{64}', value[key])
                   for key in ('launcher_sha256', 'manifest_sha256'))):
        raise ReferenceCoordinationError('REFERENCE_RELEASE_CONFIG_INVALID')
    for path in (RELEASE_BASE.parent.parent.parent, RELEASE_BASE.parent.parent,
                 RELEASE_BASE.parent, RELEASE_BASE, root):
        if not _protected(path) or not path.is_dir():
            raise ReferenceCoordinationError('REFERENCE_RELEASE_PERMISSIONS')
    launcher, manifest_path = root / 'run.py', root / 'release.json'
    if not _protected(launcher) or not _protected(manifest_path):
        raise ReferenceCoordinationError('REFERENCE_RELEASE_PERMISSIONS')
    if (hashlib.sha256(launcher.read_bytes()).hexdigest() != value['launcher_sha256']
            or hashlib.sha256(manifest_path.read_bytes()).hexdigest() != value['manifest_sha256']):
        raise ReferenceCoordinationError('REFERENCE_RELEASE_CHANGED')
    try:
        manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        raise ReferenceCoordinationError('REFERENCE_RELEASE_INVALID') from None
    expected = _archive_hashes(commit)
    if (not isinstance(manifest, dict) or manifest.get('commit') != commit
            or manifest.get('repository') != str(REPO) or manifest.get('files') != expected
            or 'historical/hikyuu/migration/run_hikyuu_reference_daily.py' not in expected):
        raise ReferenceCoordinationError('REFERENCE_RELEASE_MANIFEST_MISMATCH')
    checked_dirs = set()
    for name, digest in expected.items():
        path = root / 'code' / name
        for directory in (path.parent, *path.parent.parents):
            if directory == root:
                break
            if directory not in checked_dirs:
                if not _protected(directory) or not directory.is_dir():
                    raise ReferenceCoordinationError('REFERENCE_RELEASE_PERMISSIONS')
                checked_dirs.add(directory)
        if not _protected(path) or not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            raise ReferenceCoordinationError('REFERENCE_RELEASE_CHANGED')
    command = (str(REFERENCE_PYTHON) + ' -u ' + str(launcher) +
               ' run_hikyuu_reference_daily --execute --directory-round2'
               ' --directory-round2-sdk-root ' + sdk + ' --scoped-reference-updates')
    return 'ExecStart=' + command


def _run(args):
    return subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          text=True, timeout=30)


def _properties(unit, keys):
    result = _run(['systemctl', 'show', unit, '--no-pager', '--property=' + ','.join(keys)])
    if result.returncode:
        raise ReferenceCoordinationError('SYSTEMD_UNAVAILABLE')
    state = dict(line.split('=', 1) for line in result.stdout.splitlines() if '=' in line)
    if any(key not in state for key in keys):
        raise ReferenceCoordinationError('SYSTEMD_PROPERTIES_INCOMPLETE')
    return state


def reference_state():
    keys = ('ActiveState', 'Result', 'ExecMainStatus',
            'ExecMainStartTimestampMonotonic', 'ExecMainExitTimestampMonotonic')
    state = _properties(LEGACY_SERVICE, keys)
    try:
        state['start_us'] = int(state['ExecMainStartTimestampMonotonic'])
        state['exit_us'] = int(state['ExecMainExitTimestampMonotonic'])
    except ValueError:
        raise ReferenceCoordinationError('REFERENCE_TIMESTAMP_INVALID') from None
    return state


def verify_reference_configuration():
    """Return whether the known reference timer is enabled, refusing drift."""
    timer_state = _properties(LEGACY_TIMER, ('LoadState', 'ActiveState', 'UnitFileState'))
    active = timer_state['ActiveState'] == 'active'
    enabled = timer_state['UnitFileState'] in ('enabled', 'enabled-runtime')
    if not active and not enabled:
        if timer_state['LoadState'] not in ('loaded', 'not-found', 'masked'):
            raise ReferenceCoordinationError('REFERENCE_TIMER_UNAVAILABLE')
        service_state = _properties(LEGACY_SERVICE, ('LoadState', 'ActiveState'))
        if service_state['ActiveState'] not in ('inactive', 'failed'):
            raise ReferenceCoordinationError('REFERENCE_UNSCHEDULED_ACTIVE')
        return False
    if not active or not enabled:
        raise ReferenceCoordinationError('REFERENCE_TIMER_PARTIAL_STATE')
    if MARKER.is_symlink() or not MARKER.is_file():
        raise ReferenceCoordinationError('REFERENCE_REVIEWED_COMMIT_CHANGED')
    commit = MARKER.read_text(encoding='utf-8').strip()
    if not re.fullmatch(r'[0-9a-f]{40}', commit):
        raise ReferenceCoordinationError('REFERENCE_REVIEWED_COMMIT_CHANGED')
    files = _reviewed_config(commit)
    isolated = files.get('__isolated_release__')
    if isolated:
        expected_exec = _verify_isolated_release(isolated, commit)
        expected_condition = None
    else:
        for relative, expected in files.items():
            path = REPO / relative
            if path.is_symlink() or not path.is_file():
                raise ReferenceCoordinationError('REFERENCE_SOURCE_MISSING')
            actual = hashlib.sha256(path.read_bytes().replace(b'\r\n', b'\n')).hexdigest()
            if actual != expected:
                raise ReferenceCoordinationError('REFERENCE_SOURCE_CHANGED')
        git = ['git', '-c', 'safe.directory=' + str(REPO), '-C', str(REPO)]
        if (_run(git + ['merge-base', '--is-ancestor', commit, 'HEAD']).returncode
                or _run(git + ['diff', '--quiet', commit, '--',
                               'historical/hikyuu/migration', 'deploy/historical/hikyuu/linux']).returncode):
            raise ReferenceCoordinationError('REFERENCE_REVIEWED_PATHS_CHANGED')
        expected_exec = 'ExecStart=' + str(REPO / 'deploy/historical/hikyuu/linux/hikyuu-daily-incremental.sh')
        expected_condition = 'ExecCondition=/usr/bin/test -x ' + str(REPO / 'deploy/historical/hikyuu/linux/hikyuu-daily-incremental.sh')
    unit = _run(['systemctl', 'cat', '--no-pager', LEGACY_SERVICE])
    if unit.returncode:
        raise ReferenceCoordinationError('REFERENCE_UNIT_UNAVAILABLE')
    lines = [line.strip() for line in unit.stdout.splitlines()]
    conditions = [line for line in lines if line.startswith('ExecCondition=')]
    if ([line for line in lines if line.startswith('ExecStart=')] != [expected_exec]
            or conditions not in ([], [expected_condition] if expected_condition else [])
            or any(re.match(r'Exec(?:StartPre|StartPost|Stop|StopPost|Reload)=.+', line) for line in lines)):
        raise ReferenceCoordinationError('REFERENCE_UNIT_CHANGED')
    typ = _run(['systemctl', 'show', LEGACY_SERVICE, '--no-pager', '--property=Type', '--value'])
    if typ.returncode or typ.stdout.strip() != 'oneshot':
        raise ReferenceCoordinationError('REFERENCE_UNIT_TYPE_CHANGED')
    timer = _run(['systemctl', 'cat', '--no-pager', LEGACY_TIMER])
    timer_lines = [line.strip() for line in timer.stdout.splitlines()]
    if (timer.returncode or [x for x in timer_lines if x.startswith('OnCalendar=')] !=
            ['OnCalendar=Mon..Fri *-*-* 15:30:00 Asia/Shanghai'] or
            [x for x in timer_lines if x.startswith('Unit=')] != ['Unit=' + LEGACY_SERVICE]):
        raise ReferenceCoordinationError('REFERENCE_TIMER_CHANGED')
    reference_state()  # Validate systemd's timestamp properties at install time.
    return True


def wait_for_reference(*, stop, clock=time.monotonic, sleep=time.sleep, now=today, timeout=480):
    """Wait for today's scheduled reference run; a prior day's success is insufficient."""
    if not verify_reference_configuration():
        return 'REFERENCE_TIMER_DISABLED'
    started_at = now().astimezone(ZONE)
    if started_at.weekday() >= 5:
        return 'REFERENCE_WEEKEND_NOT_SCHEDULED'
    day = started_at.date()
    market_close = started_at.replace(hour=15, minute=30, second=0, microsecond=0)
    deadline = clock() + timeout
    while not stop():
        current = now().astimezone(ZONE)
        if current.date() != day:
            raise ReferenceCoordinationError('REFERENCE_WAIT_DAY_CHANGED')
        mono = clock()
        state = reference_state()
        elapsed = (current - market_close).total_seconds()
        age = mono - state['start_us'] / 1_000_000
        started_today = state['start_us'] > 0 and -1 <= age <= elapsed + 0.25
        exited = state['exit_us'] >= state['start_us'] > 0
        if started_today and exited and state['ActiveState'] in ('inactive', 'failed'):
            if state['Result'] != 'success' or state['ExecMainStatus'] != '0':
                # The reviewed reference-only service cannot write K-lines.
                # Its failure may leave the catalog stale, but must not cancel
                # the independent market-data run.
                if not verify_reference_configuration():
                    return 'REFERENCE_TIMER_DISABLED'
                return 'REFERENCE_RUN_FAILED'
            if not verify_reference_configuration():
                return 'REFERENCE_TIMER_DISABLED'
            return 'REFERENCE_RUN_FINISHED'
        if mono >= deadline:
            # A still-running reviewed reference service only writes base data.
            # Freeze the currently visible catalog and report its uncertain age.
            if not verify_reference_configuration():
                return 'REFERENCE_TIMER_DISABLED'
            return 'REFERENCE_RUN_NOT_FINISHED'
        sleep(5)
    raise ReferenceCoordinationError('REFERENCE_WAIT_STOPPED')
