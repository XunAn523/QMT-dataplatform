"""Reconcile two reviewed API version registrations without restarting services.

The approved SHA comes from the reviewed subscription-query Git commit, never
from the observed processes. Both original configuration hashes are pinned.
"""

import argparse
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
import urllib.request

from deploy.realtime.linux.roll_postclose_derived import put, run, snapshot
from scripts.verify.monitor_realtime_production import (
    _process_release, component_release_check, validate_component_releases,
    validate_http_compat_releases,
)


REPO = Path('/home/xuanling/data-platform-acceptance')
REF = 'origin/codex/optimization-20261017-weekend'
PROFILE = Path('/etc/data-platform/realtime/component-release-profile.json')
COMPAT = Path('/etc/data-platform/realtime/http-compat-releases.json')
BEFORE_PROFILE_SHA256 = '4af4591d6fec5a7f23d0e3db1dbd2a91f92dc1051f6050e5b6d32a69a2712908'
BEFORE_COMPAT_SHA256 = '97e43154cbd5b589693f87ce8a209091f139a8671f7061346455166447afc969'
PREVIOUS_API = '6aee3ef78c345d291e19947e550a1f35291899e9'
APPROVED_API = '3f31f5ffd524d0b1651dbe5286463ab101f7a373'
API_UNITS = ('data-platform-realtime-legacy-api.service',
             'data-platform-realtime-legacy-api-replica.service')
WRITER = 'data-platform-realtime-compat-writer.service'
LOCKS = ('/run/data-platform-realtime/native-poller-deploy.lock',
         '/run/lock/data-platform-cold-cutover.lock',
         '/run/lock/data-platform-postclose.lock',
         '/run/data-platform-realtime/qmt-recovery.lock',
         '/run/lock/data-platform-optimization-release.lock')
TIMER = 'data-platform-realtime-long-run-monitor.timer'
MONITOR = 'data-platform-realtime-long-run-monitor.service'


def sha256(raw):
    return hashlib.sha256(raw).hexdigest()


def proposed_profiles(previous, compat):
    """Change exactly the two API entries in both explicit approval registries."""
    old = validate_component_releases(previous)
    old_compat = validate_http_compat_releases(compat)
    if old_compat[WRITER] != old[WRITER] or any(
        old[unit] != PREVIOUS_API or old_compat[unit] != PREVIOUS_API
        for unit in API_UNITS
    ):
        raise ValueError('API or compatibility-writer approval baseline drifted')
    new = dict(previous, components={**old, **{unit: APPROVED_API for unit in API_UNITS}},
               profile_id='postclose-derived-79e1a1f06740-api-3f31f5ffd524')
    new_compat = {**old_compat, **{unit: APPROVED_API for unit in API_UNITS}}
    validate_component_releases(new)
    validate_http_compat_releases(new_compat)
    if {unit for unit in old if old[unit] != new['components'][unit]} != set(API_UNITS):
        raise ValueError('unreviewed component approval mutation')
    return new, new_compat


def verify_artifact(git):
    """Check deployed API and its legacy dependencies against the approved Git object."""
    payload = subprocess.run(
        [*git, 'archive', '--format=tar', APPROVED_API, '--',
         'realtime/legacy_compat', 'quant', 'contracts/realtime/legacy'],
        capture_output=True, check=True, timeout=30,
    ).stdout
    root = Path('/opt/data-platform/releases') / APPROVED_API
    checked = []
    with tarfile.open(fileobj=io.BytesIO(payload)) as archive:
        for member in archive.getmembers():
            if member.isdir():
                continue
            if not member.isfile() or Path(member.name).is_absolute() or '..' in Path(member.name).parts:
                raise RuntimeError('unsafe approved Git artifact member')
            path = root / member.name
            if path.is_symlink() or not path.is_file() or path.read_bytes() != archive.extractfile(member).read():
                raise RuntimeError('deployed API file differs from approved Git: ' + member.name)
            checked.append(member.name)
    if not checked:
        raise RuntimeError('approved API Git artifact is empty')
    return {'approved_commit': APPROVED_API, 'checked_files': len(checked), 'mismatches': []}


def api_scope(port):
    with urllib.request.urlopen(f'http://127.0.0.1:{port}/api/v1/realtime/subscriptions', timeout=5) as response:
        if response.status != 200 or response.headers.get('X-Subscription-Verification') != 'active':
            raise RuntimeError('API scope is not actively verified')
        return json.load(response), response.headers.get('X-Subscription-Manifest-Sha256')


def apply(commit):
    import fcntl

    now = datetime.now(timezone(timedelta(hours=8)))
    if os.geteuid() != 0 or not re.fullmatch('[0-9a-f]{40}', commit):
        raise ValueError('root and full pinned tool SHA required')
    if now.date().isoformat() != '2026-10-19' or now.hour < 15:
        raise RuntimeError('outside approved post-close date')
    git = ('git', '-c', f'safe.directory={REPO}', '-C', str(REPO))
    if (run(*git, 'status', '--porcelain') or run(*git, 'rev-parse', 'HEAD') != commit
            or run(*git, 'rev-parse', REF) != commit
            or Path(__file__).resolve() != REPO / 'deploy/realtime/linux/reconcile_subscription_api_profile_20261019.py'):
        raise RuntimeError('tool must run from a clean pushed pinned Git checkout')
    with ExitStack() as stack:
        for name in LOCKS:
            handle = stack.enter_context(open(name, 'a'))
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if PROFILE.is_symlink() or COMPAT.is_symlink() or not PROFILE.is_file() or not COMPAT.is_file():
            raise RuntimeError('approval registries must be regular files')
        saved = {PROFILE: PROFILE.read_bytes(), COMPAT: COMPAT.read_bytes()}
        if sha256(saved[PROFILE]) != BEFORE_PROFILE_SHA256 or sha256(saved[COMPAT]) != BEFORE_COMPAT_SHA256:
            raise RuntimeError('approval registry bytes differ from reviewed baseline')
        profile, compat = proposed_profiles(json.loads(saved[PROFILE]), json.loads(saved[COMPAT]))
        units = tuple(profile['components'])
        before = snapshot(units)
        actual = {unit: _process_release(int(state['MainPID'])) for unit, state in before.items()}
        expected = validate_component_releases(profile)
        verification = component_release_check(expected, actual)
        if verification['status'] != 'PASS':
            raise RuntimeError('actual components do not match the explicit reviewed candidate profile')
        for unit in API_UNITS:
            pid = before[unit]['MainPID']
            fields = Path(f'/proc/{pid}/environ').read_bytes().split(b'\0')
            if b'PYTHONPATH=/opt/data-platform/releases/' + APPROVED_API.encode() not in fields:
                raise RuntimeError('API process Python path differs from its approved release')
            effective = run('systemctl', 'show', unit, '-p', 'ExecStart', '--value')
            if f'PYTHONPATH=/opt/data-platform/releases/{APPROVED_API}' not in effective:
                raise RuntimeError('API effective ExecStart differs from approved release')
        artifact = verify_artifact(git)
        scopes = {port: api_scope(port) for port in (26011, 26013, 26001)}
        if len({json.dumps(value, sort_keys=True) for value in scopes.values()}) != 1:
            raise RuntimeError('HTTP API subscription scopes disagree')
        if run('systemctl', 'is-active', TIMER) != 'active':
            raise RuntimeError('formal monitor timer is inactive')
        effective_units = {unit: sha256(run('systemctl', 'cat', unit).encode()) for unit in units}
        root = Path('/var/lib/data-platform/realtime/deployment') / ('release-profile-20261019-' + now.strftime('%H%M%S'))
        root.mkdir(mode=0o700)
        for path, raw in saved.items():
            put(root / ('before-' + path.name), raw, 0o600)
        report = {'tool_commit': commit, 'passed': False, 'approved_api_commit': APPROVED_API,
                  'changed_approval_units': list(API_UNITS), 'unchanged_approval_units': 35,
                  'artifact_verification': artifact, 'before_processes': before,
                  'services_restarted': [], 'rollback_performed': False,
                  'decision': 'retain the reviewed requested read-only subscription API release'}

        def protect():
            if snapshot(units) != before:
                raise RuntimeError('a production component process changed during registration repair')
            if any(sha256(run('systemctl', 'cat', unit).encode()) != digest for unit, digest in effective_units.items()):
                raise RuntimeError('effective production unit configuration changed')
            if run('systemctl', 'is-active', TIMER) != 'active':
                raise RuntimeError('formal monitoring timer stopped')

        touched = False
        try:
            protect()
            if any(path.read_bytes() != raw for path, raw in saved.items()):
                raise RuntimeError('approval baseline changed before installation')
            touched = True
            put(COMPAT, json.dumps(compat, indent=2, sort_keys=True) + '\n')
            put(PROFILE, json.dumps(profile, indent=2, sort_keys=True) + '\n')
            protect()
            installed = validate_component_releases(json.loads(PROFILE.read_bytes()))
            installed_compat = validate_http_compat_releases(json.loads(COMPAT.read_bytes()))
            if installed != expected or installed_compat != compat:
                raise RuntimeError('installed approvals differ from reviewed plan')
            for port, expected_scope in scopes.items():
                if api_scope(port) != expected_scope:
                    raise RuntimeError('API scope changed during registry-only repair')
            report['verification'] = component_release_check(installed, actual)
            # Run only the existing bounded formal monitor; unrelated checks may
            # keep its exit status nonzero. No resident production unit restarts.
            evidence = Path('/var/lib/data-platform/realtime/monitor/evidence/2026-10-19.jsonl')
            report['formal_monitor_exit_codes'] = []
            for _ in range(2):
                monitor = subprocess.run(['systemctl', 'start', MONITOR], capture_output=True, timeout=90)
                report['formal_monitor_exit_codes'].append(monitor.returncode)
                with evidence.open('rb') as handle:
                    handle.seek(max(0, evidence.stat().st_size - 262144))
                    latest = json.loads(handle.read().splitlines()[-1])
                # A timer invocation already in progress may have read the old
                # registry. Allow one serial follow-up, never parallel monitors.
                if latest.get('component_release_profile') == profile:
                    break
            report['formal_monitor'] = {
                'observed_at_utc': latest.get('observed_at_utc'),
                'release_uniform': latest['checks']['release_uniform'],
                'component_release_verification': latest['component_release_verification'],
                'failed_checks': [name for name, passed in latest['checks'].items() if not passed],
            }
            if (latest.get('component_release_profile') != profile
                    or latest['checks']['release_uniform'] is not True
                    or latest['component_release_verification']['status'] != 'PASS'):
                raise RuntimeError('formal release verification did not pass')
            protect()
            report['passed'] = True
        except BaseException as error:
            report['error_type'] = type(error).__name__
            report['error'] = str(error)
            if touched:
                for path, raw in saved.items():
                    put(path, raw)
                report['rollback_performed'] = True
            raise
        finally:
            report['finished_at_utc'] = datetime.now(timezone.utc).isoformat()
            report['after_config_sha256'] = {str(path): sha256(path.read_bytes()) for path in saved}
            put(root / 'acceptance.json', json.dumps(report, indent=2), 0o600)
            print(json.dumps({'evidence': str(root), **{key: value for key, value in report.items() if key != 'before_processes'}}), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tool-commit', required=True)
    apply(parser.parse_args().tool_commit)
