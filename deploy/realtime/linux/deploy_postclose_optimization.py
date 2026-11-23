"""Deploy exactly cold-query, legacy Parquet writer, and their monitor metadata.

The source, datacenter, raw writer, eight original gateways, Nginx, shared
environment and global release are immutable.  A dry run is the default.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
import os
from pathlib import Path
from queue import Queue
import re
import subprocess
import tarfile
import tempfile
from threading import Event
import time
import urllib.request

from realtime.deployment.optimization_release import (
    CANDIDATE_UNITS, COLD_UNIT, WRITER_UNIT, DEPENDENCY_FIELDS, build_plan,
)
from scripts.verify.acceptance_snapshot import PROTECTED, RESIDENTS, collect, process_state

TZ = timezone(timedelta(hours=8))
REPO = Path('/home/xuanling/data-platform-acceptance')
RELEASES = Path('/opt/data-platform/releases')
BEFORE_PROFILE = Path('deployment/realtime/component-release-profile-20261015-before-optimization.json')
EVIDENCE_ROOT = Path('/var/lib/data-platform/realtime/deployment')
LOCKS = ('/run/data-platform-realtime/native-poller-deploy.lock',
         '/run/data-platform-realtime/original-poller-isolation.lock',
         '/run/data-platform-realtime/qmt-recovery.lock',
         '/run/lock/data-platform-cold-cutover.lock',
         '/run/lock/data-platform-postclose.lock',
         '/run/lock/data-platform-optimization-release.lock')
ORIGINAL_ROUTES = (('/ws/quote', 'quote_snapshot'),
                   ('/ws/poller/l2/quote', 'l2_snapshot'),
                   ('/ws/poller/l2/order', 'subscribed'),
                   ('/ws/poller/l2/transaction', 'subscribed'))
MUTABLE_FILES = tuple(
    f'/etc/systemd/system/{unit}.d/90-optimization-release.conf' for unit in CANDIDATE_UNITS
) + ('/etc/data-platform/realtime/component-release-profile.json',
     '/etc/data-platform/realtime/cold-query-release.json',
     '/etc/data-platform/realtime/legacy-parquet-release.json',
     '/usr/local/libexec/data-platform-realtime-production-monitor.py')


def run(*args: str, timeout: int = 60) -> str:
    result = subprocess.run(args, capture_output=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f'command_failed:{args[0]}:{result.returncode}')
    if len(result.stdout) > 4 * 1024 * 1024:
        raise RuntimeError('command_output_budget')
    return result.stdout.decode('utf-8', errors='strict').strip()


def sha256(path: Path) -> str:
    value = hashlib.sha256()
    with path.open('rb') as handle:
        while block := handle.read(1024 * 1024): value.update(block)
    return value.hexdigest()


def atomic(path: Path, data: bytes, mode: int = 0o644) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    previous = path.stat() if path.exists() else None
    fd, name = tempfile.mkstemp(prefix='.optimization-', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as handle:
            handle.write(data); handle.flush(); os.fsync(handle.fileno())
        os.chmod(name, previous.st_mode & 0o777 if previous else mode)
        if previous: os.chown(name, previous.st_uid, previous.st_gid)
        os.replace(name, path)
    finally:
        if os.path.exists(name): os.unlink(name)


def atomic_link(path: Path, target: Path) -> None:
    if not target.is_file() or not target.resolve().is_relative_to(RELEASES):
        raise RuntimeError('monitor_target_not_immutable_release')
    candidate = path.with_name(path.name + '.optimization-link')
    candidate.unlink(missing_ok=True)
    os.symlink(target, candidate)
    try: os.replace(candidate, path)
    finally: candidate.unlink(missing_ok=True)


def _git(*args: str) -> str:
    return run('git', '--no-optional-locks', '-c', f'safe.directory={REPO}', '-C', str(REPO), *args)


def verify_git_object(commit: str) -> None:
    if not re.fullmatch('[0-9a-f]{40}', commit): raise ValueError('full_git_sha_required')
    if _git('status', '--porcelain'): raise RuntimeError('server_checkout_not_clean')
    _git('cat-file', '-e', commit + '^{commit}')
    refs = _git('for-each-ref', '--format=%(refname)', '--contains', commit, 'refs/remotes/origin/')
    if not refs: raise RuntimeError('candidate_not_fetched_from_origin')


def build_release(commit: str) -> Path:
    verify_git_object(commit)
    release = RELEASES / commit
    payload = subprocess.run(
        ['git', '--no-optional-locks', '-c', f'safe.directory={REPO}', '-C', str(REPO),
         'archive', '--format=tar', commit], check=True, capture_output=True, timeout=90,
    ).stdout
    with tarfile.open(fileobj=io.BytesIO(payload)) as archive:
        members = archive.getmembers()
        if len(members) > 50000: raise RuntimeError('release_member_budget')
        for member in members:
            if (member.name.startswith('/') or '..' in Path(member.name).parts
                    or not (member.isfile() or member.isdir())):
                raise RuntimeError('unsafe_git_archive')
        if release.exists():
            marker = release / '.data-platform-release-commit'
            if release.is_symlink() or not release.is_dir() or not marker.is_file() or marker.read_text().strip() != commit:
                raise RuntimeError('immutable_release_marker_mismatch')
            for member in members:
                if member.isfile():
                    source = archive.extractfile(member)
                    if source is None or not (release / member.name).is_file() or (release / member.name).read_bytes() != source.read():
                        raise RuntimeError('immutable_release_content_mismatch')
            return release
    staging = RELEASES / ('.optimization-' + commit)
    if staging.exists(): raise RuntimeError('release_staging_exists')
    staging.mkdir(mode=0o700)
    with tarfile.open(fileobj=io.BytesIO(payload)) as archive:
        members = archive.getmembers()
        for member in members:
            path = staging / member.name
            if member.isdir(): path.mkdir(parents=True, exist_ok=True)
            else:
                path.parent.mkdir(parents=True, exist_ok=True)
                source = archive.extractfile(member)
                if source is None: raise RuntimeError('git_archive_member_missing')
                with path.open('wb') as target: target.write(source.read())
                path.chmod(0o555 if member.mode & 0o111 else 0o444)
    marker = staging / '.data-platform-release-commit'
    atomic(marker, (commit + '\n').encode(), 0o444)
    marker.chmod(0o444)
    for path in sorted(staging.rglob('*'), reverse=True):
        if path.is_dir(): path.chmod(0o555)
    staging.chmod(0o555); staging.rename(release)
    return release


def dependency_evidence(unit: str) -> dict[str, str]:
    fields = (*DEPENDENCY_FIELDS, 'Wants')
    output = run('systemctl', 'show', unit, *(item for field in fields for item in ('-p', field)))
    result = dict(line.split('=', 1) for line in output.splitlines() if '=' in line)
    if set(result) != set(fields): raise RuntimeError('dependency_evidence_incomplete')
    return result


def effective_execstart(unit: str) -> str:
    value = run('systemctl', 'show', unit, '-p', 'ExecStart', '--value')
    match = re.fullmatch(r'\{ path=[^;]+ ; argv\[\]=(.*?) ; ignore_errors=.* \}', value)
    if not match: raise RuntimeError('effective_execstart_unrecognized')
    return match.group(1)


def verify_profile(snapshot: dict, profile: dict) -> None:
    components = profile.get('components')
    if set(snapshot.get('states', {})) != set(RESIDENTS) or set(components or {}) != set(RESIDENTS):
        raise RuntimeError('exact_37_component_inventory_required')
    mismatches = [unit for unit in RESIDENTS
                  if snapshot['states'][unit].get('release') != components[unit]]
    if mismatches: raise RuntimeError('component_profile_drift:' + ','.join(mismatches))


def verify_protected(before: dict, current: dict) -> None:
    if before.get('boot_id') != current.get('boot_id') or set(current.get('protected', ())) != set(PROTECTED):
        raise RuntimeError('protected_host_or_inventory_changed')
    for unit in PROTECTED:
        if before['states'][unit] != current['states'][unit]:
            raise RuntimeError('protected_process_changed:' + unit)


def hold_original(route: str, expected: str, stop: Event, ready: Queue) -> dict:
    from websockets.sync.client import connect
    result = dict(route=route, connected=False, subsequent_frames=0)
    try:
        with connect('ws://127.0.0.1:26001' + route + '?symbols=601318.SH',
                     proxy=None, open_timeout=5, close_timeout=2) as websocket:
            first = json.loads(websocket.recv(timeout=5))
            if first.get('type') != expected:
                raise RuntimeError('original_first_frame_contract')
            result['connected'] = True; ready.put(True)
            while not stop.is_set():
                try: websocket.recv(timeout=1); result['subsequent_frames'] += 1
                except TimeoutError: pass
        return result
    except Exception as error:
        if not result['connected']: ready.put(False)
        result.update(connected=False, error_type=type(error).__name__)
        return result


def stable_checkpoint(sample=lambda: collect(), pause=time.sleep) -> tuple[dict, dict]:
    first = sample(); pause(3); second = sample()
    if first.get('checkpoint') != second.get('checkpoint'):
        raise RuntimeError('checkpoint_not_static_after_close')
    verify_protected(first, second)
    return first, second


def writer_processes() -> list[int]:
    matches = []
    for item in Path('/proc').iterdir():
        if not item.name.isdigit(): continue
        try: command = (item / 'cmdline').read_bytes().replace(b'\0', b' ').decode()
        except (FileNotFoundError, ProcessLookupError, PermissionError): continue
        if 'realtime.legacy_compat.parquet_checkpoint_service' in command: matches.append(int(item.name))
    return matches


def wait_unit(unit: str, commit: str, *, seconds: int = 75) -> dict:
    deadline = time.monotonic() + seconds; last = None
    while time.monotonic() < deadline:
        value = process_state(unit); last = value
        if value['ActiveState'] == 'active' and int(value['MainPID']) > 0 and value['release'] == commit:
            return value
        time.sleep(2)
    raise RuntimeError('candidate_unit_not_ready:' + unit + ':' + json.dumps(last))


def health() -> dict:
    with urllib.request.urlopen('http://127.0.0.1:28769/health', timeout=3) as response:
        body = response.read(1024 * 1024 + 1)
    if len(body) > 1024 * 1024: raise RuntimeError('cold_health_budget')
    return json.loads(body)


def backup_files(root: Path) -> list[dict]:
    result = []
    for index, name in enumerate(MUTABLE_FILES):
        path = Path(name); item = dict(path=name, existed=path.exists(), link=None)
        if path.is_symlink(): item['link'] = os.readlink(path)
        elif path.exists():
            item['mode'] = path.stat().st_mode & 0o777
            atomic(root / f'file-{index:02d}.backup', path.read_bytes(), 0o600)
        result.append(item)
    return result


def restore_files(root: Path, saved: list[dict]) -> list[str]:
    failures = []
    for index, item in reversed(list(enumerate(saved))):
        try:
            path = Path(item['path'])
            if item['link'] is not None: atomic_link(path, Path(item['link']))
            elif item['existed']: atomic(path, (root / f'file-{index:02d}.backup').read_bytes(), item['mode'])
            else: path.unlink(missing_ok=True)
        except Exception: failures.append('restore:' + item['path'])
    return failures


def write_plan_files(plan: dict, *, unit: str | None = None) -> None:
    for name, value in plan['files'].items():
        if unit is not None and name != f'/etc/systemd/system/{unit}.d/90-optimization-release.conf':
            continue
        if unit is None and name.startswith('/etc/systemd/system/'):
            continue
        body = value if isinstance(value, str) else json.dumps(value, sort_keys=True, indent=2) + '\n'
        atomic(Path(name), body.encode())


def deploy(*, monitor_commit: str, cold_commit: str, parquet_commit: str, execute: bool) -> int:
    import fcntl
    now = datetime.now(TZ)
    for commit in (monitor_commit, cold_commit, parquet_commit): verify_git_object(commit)
    profile = json.loads(_git('show', f'{monitor_commit}:{BEFORE_PROFILE.as_posix()}'))
    dependencies = {unit: dependency_evidence(unit) for unit in CANDIDATE_UNITS}
    execstarts = {unit: effective_execstart(unit) for unit in CANDIDATE_UNITS}
    plan = build_plan(candidate_commit=monitor_commit,
                      component_candidates={COLD_UNIT: cold_commit, WRITER_UNIT: parquet_commit},
                      previous_profile=profile, execstarts=execstarts,
                      dependencies={u: {k: v for k, v in d.items() if k in DEPENDENCY_FIELDS}
                                    for u, d in dependencies.items()}, now=now)
    if not execute:
        print(json.dumps(plan, sort_keys=True, indent=2)); return 0
    if os.geteuid() != 0: raise RuntimeError('root_required')
    if now.hour >= 23: raise RuntimeError('deployment_window_closed_for_day')
    releases = {commit: build_release(commit) for commit in (monitor_commit, cold_commit, parquet_commit)}
    evidence = EVIDENCE_ROOT / ('optimization-' + now.strftime('%Y%m%dT%H%M%S') + '-' + monitor_commit[:12])
    evidence.mkdir(mode=0o700)
    with ExitStack() as stack:
        for name in LOCKS:
            handle = stack.enter_context(open(name, 'a'))
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        baseline = collect(); verify_profile(baseline, profile)
        if baseline['monitor_timer'] != 'active' or baseline['pressure_policy'] != 'disabled-production':
            raise RuntimeError('monitor_or_pressure_policy_gate')
        for values in dependencies.values():
            for dependency in values['Wants'].split():
                if dependency.endswith('.service') and run('systemctl', 'is-active', dependency) != 'active':
                    raise RuntimeError('inactive_wanted_dependency:' + dependency)
        old_writer_pids = writer_processes()
        unit_writer_pid = int(baseline['states'][WRITER_UNIT]['MainPID'])
        if old_writer_pids not in ([], [unit_writer_pid]): raise RuntimeError('writer_not_exclusive')
        stable_checkpoint()
        cursor = Path('/var/lib/xuanling/m1-l2-relay-spool/current-platform-cursor.json')
        if not cursor.is_file(): raise RuntimeError('writer_cursor_missing')
        atomic(evidence / 'writer-cursor.before.json', cursor.read_bytes(), 0o600)
        saved = backup_files(evidence)
        atomic(evidence / 'rollback-manifest.json', json.dumps(saved, indent=2).encode(), 0o600)
        atomic(evidence / 'baseline.json', json.dumps(baseline, indent=2).encode(), 0o600)
        atomic(evidence / 'plan.json', json.dumps(plan, indent=2).encode(), 0o600)
        changed = []; report = dict(passed=False, live_market_acceptance='UNVERIFIED',
                                    monitor_commit=monitor_commit, component_candidates=plan['component_candidates'],
                                    protected_baseline_units=list(PROTECTED), planned_restarts=[])
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=4)); stop = Event(); ready = Queue()
        sessions = [pool.submit(hold_original, route, expected, stop, ready)
                    for route, expected in ORIGINAL_ROUTES]
        try:
            if not all(ready.get(timeout=10) for _ in ORIGINAL_ROUTES):
                raise RuntimeError('original_ws_preflight')
            for unit in (WRITER_UNIT, COLD_UNIT):
                verify_protected(baseline, collect())
                run('systemctl', 'stop', unit, timeout=180)
                if unit == WRITER_UNIT and writer_processes(): raise RuntimeError('second_or_stale_writer_process')
                write_plan_files(plan, unit=unit)
                run('systemctl', 'daemon-reload')
                changed.append(unit); report['planned_restarts'].append(unit)
                run('systemctl', 'start', unit, timeout=180)
                wait_unit(unit, plan['component_candidates'][unit])
                verify_protected(baseline, collect())
            time.sleep(20)
            cold_health = health()
            if (cold_health.get('status') != 'ok' or cold_health.get('hot_path_shared') is not False
                    or cold_health.get('release_commit') != cold_commit
                    or cold_health.get('bar_projection', {}).get('error_type')):
                raise RuntimeError('cold_health_gate')
            write_plan_files(plan)
            atomic_link(Path(plan['monitor_path']), Path(plan['monitor_target']))
            if run('systemctl', 'is-active', 'data-platform-realtime-long-run-monitor.timer') != 'active':
                raise RuntimeError('formal_monitor_timer_changed')
            after = collect(); verify_protected(baseline, after)
            verify_profile(after, plan['profile'])
            if any(session.done() for session in sessions):
                raise RuntimeError('original_ws_disconnected_during_deployment')
            report.update(passed=True, protected_after=after, cold_health=cold_health,
                          writer_processes=writer_processes(), rollback_required=False)
        except BaseException as error:
            failures = restore_files(evidence, saved)
            try: run('systemctl', 'daemon-reload')
            except Exception: failures.append('daemon-reload')
            for unit in reversed(changed):
                try: run('systemctl', 'restart', unit, timeout=180)
                except Exception: failures.append('restart:' + unit)
            try: verify_protected(baseline, collect())
            except Exception: failures.append('protected-verification')
            report.update(rolled_back=True, error_type=type(error).__name__, reason=str(error),
                          rollback_failures=failures, rollback_cursor_restored=False)
        finally:
            stop.set()
            report['held_original_ws'] = [session.result(timeout=8) for session in sessions]
            report['passed'] = report['passed'] and all(item['connected'] for item in report['held_original_ws'])
        data = json.dumps(report, sort_keys=True, indent=2).encode()
        atomic(evidence / 'acceptance.json', data, 0o600)
        atomic(evidence / 'acceptance.json.sha256', (hashlib.sha256(data).hexdigest() + '  acceptance.json\n').encode(), 0o600)
        print(json.dumps(dict(passed=report['passed'], evidence=str(evidence),
                              reason=report.get('reason'), rollback_failures=report.get('rollback_failures', []))))
        return 0 if report['passed'] else 1


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--monitor-commit', required=True)
    parser.add_argument('--cold-commit', required=True)
    parser.add_argument('--parquet-commit', required=True)
    parser.add_argument('--execute', action='store_true')
    values = parser.parse_args()
    raise SystemExit(deploy(monitor_commit=values.monitor_commit, cold_commit=values.cold_commit,
                            parquet_commit=values.parquet_commit, execute=values.execute))
