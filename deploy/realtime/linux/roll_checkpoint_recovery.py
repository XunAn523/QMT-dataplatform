"""One-component recovery rollout. Default is read-only preflight, not deployment.

Only checkpoint-worker may stop/start. No data restore, source, raw writer,
gateway, nginx, shared release, dependency or monitoring mutation is permitted.
"""
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
from queue import Queue
import re
import shutil
import subprocess
import tarfile
from threading import Event
import time
import urllib.request

from deploy.realtime.linux.roll_postclose_derived import run, put
from realtime.deployment.native_poller import layout
from realtime.deployment.stream_isolation import layout as stream_layout

BASE = '9dfeaa0d91ececb6fb00a0c343e8a805d09c9fe6'
UNIT = 'data-platform-realtime-checkpoint-worker.service'
PYTHON = '/opt/data-platform/venv-realtime-core/bin/python'
REPO = Path('/home/xuanling/data-platform-acceptance')
GIT = ('git', '--no-optional-locks', '-c', f'safe.directory={REPO}', '-C', str(REPO))
DROPIN = Path('/etc/systemd/system')/(UNIT+'.d')/'98-checkpoint-recovery.conf'
TIMER = 'data-platform-realtime-long-run-monitor.timer'
LOCKS = (
    '/run/data-platform-realtime/native-poller-deploy.lock',
    '/run/data-platform-realtime/original-poller-isolation.lock',
    '/run/data-platform-realtime/qmt-recovery.lock',
    '/run/lock/data-platform-cold-cutover.lock',
    '/run/lock/data-platform-postclose.lock',
)
REVIEWED = frozenset('realtime/runtime/'+name+'.py' for name in
                    ('derived_offset', 'qmt_pipeline', 'role_service'))
STATE_ROOTS = tuple(Path('/var/lib/data-platform/realtime')/p for p in
                    ('l2', 'bars', 'checkpoint-offset'))


def sha(data):
    return hashlib.sha256(data).hexdigest()


def candidate_config(commit):
    if not re.fullmatch('[0-9a-f]{40}', commit):
        raise ValueError('full candidate SHA required')
    return ('[Service]\nExecStart=\n'
            f'ExecStart=/usr/bin/env PYTHONPATH=/opt/data-platform/releases/{commit} '
            f'DATA_PLATFORM_REALTIME_RELEASE_COMMIT={commit} '
            f'{PYTHON} -m realtime.runtime.role_service --role checkpoint-worker\n'
            'Environment=DATA_PLATFORM_REALTIME_RECOVERY_MAX_RECORDS=50000\n'
            'TimeoutStartSec=16min\n'
            'Restart=no\n')


def service_action(action, unit=UNIT):
    if unit != UNIT or action not in {'stop', 'start'}:
        raise ValueError('only checkpoint stop/start allowed')
    if action == 'start':
        return run('systemctl', 'start', '--no-block', unit)
    return run('systemctl', 'stop', unit, timeout=60)


def states(names):
    result = {}
    for name in names:
        fields = run('systemctl', 'show', name, '-p', 'MainPID', '-p', 'ActiveState',
                     '-p', 'NRestarts', '-p', 'ExecMainStartTimestampMonotonic')
        value = dict(row.split('=', 1) for row in fields.splitlines())
        pid = int(value['MainPID'])
        try:
            env = Path(f'/proc/{pid}/environ').read_bytes().split(b'\0')
            values = [p.split(b'=', 1)[1].decode() for p in env
                      if p.startswith(b'DATA_PLATFORM_REALTIME_RELEASE_COMMIT=')]
            value['release'] = values[0] if len(values) == 1 else None
        except (FileNotFoundError, ProcessLookupError):
            value['release'] = None
        result[name] = value
    return result


def protected_names():
    return tuple(e['unit'] for e in layout()) + tuple(
        f'data-platform-realtime-{role}.service'
        for role in ('qmt-source', 'qmt-datacenter', 'raw-worker'))


def resident_names():
    roles = ('archive-worker', 'bar-worker-replica', 'bar-worker', 'checkpoint-worker',
             'cold-query', 'compat-writer', 'fitted-gateway-replica', 'fitted-gateway',
             'legacy-api-replica', 'legacy-api', 'legacy-factor-api-replica',
             'legacy-factor-api', 'legacy-gateway-replica', 'legacy-gateway',
             'legacy-parquet-writer', 'metrics-worker', 'qmt-datacenter', 'qmt-source',
             'raw-worker', 'ws-gateway-replica', 'ws-gateway', 'l2-worker', 'l2-worker-replica')
    return tuple(sorted({f'data-platform-realtime-{role}.service' for role in roles}.union(
        (e['unit'] for e in layout()), (e['unit'] for e in stream_layout()))))


def metric_text():
    with urllib.request.urlopen('http://127.0.0.1:9108/metrics', timeout=4) as r:
        return r.read(2 * 1024 * 1024).decode()


def subscription_gate(body):
    values = re.findall(r'^data_platform_realtime_active_subscription_count(?:\{[^}]*\})?\s+([0-9.eE+-]+)$', body, re.M)
    if sum(map(float, values)) != 32:
        raise RuntimeError('expected 32 source subscriptions')


def checkpoint_offset():
    return json.loads((STATE_ROOTS[2]/'derived-offset.json').read_text())


def state_files(roots=STATE_ROOTS):
    files = []
    total = 0
    for root in roots:
        if root.is_symlink() or not root.is_dir():
            raise RuntimeError('invalid state root')
        for p in root.rglob('*'):
            if p.is_symlink():
                raise RuntimeError('symlink in checkpoint state')
            if p.is_file():
                size = p.stat().st_size
                total += size
                if size > 16*1024*1024 or total > 64*1024*1024 or len(files) >= 5000:
                    raise RuntimeError('checkpoint backup exceeds reviewed budget')
                files.append(p)
    return files


def build_release(commit):
    release = Path('/opt/data-platform/releases')/commit
    payload = subprocess.run([*GIT, 'archive', '--format=tar', commit],
                             check=True, capture_output=True, timeout=60).stdout
    with tarfile.open(fileobj=io.BytesIO(payload)) as archive:
        members = archive.getmembers()
        for m in members:
            if m.name.startswith('/') or '..' in Path(m.name).parts or not (m.isfile() or m.isdir()):
                raise RuntimeError('unsafe Git archive')
        if release.exists():
            if (release/'.data-platform-release-commit').read_text().strip() != commit:
                raise RuntimeError('release marker mismatch')
            for m in members:
                if m.isfile() and (release/m.name).read_bytes() != archive.extractfile(m).read():
                    raise RuntimeError('immutable release mismatch')
            return release
        staging = release.with_name('.checkpoint-'+commit)
        staging.mkdir(mode=0o700)
        for m in members:
            p = staging/m.name
            if m.isdir():
                p.mkdir(parents=True, exist_ok=True)
            else:
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_bytes(archive.extractfile(m).read())
                p.chmod(0o555 if m.mode & 0o111 else 0o444)
        (staging/'.data-platform-release-commit').write_text(commit+'\n')
        (staging/'.data-platform-release-commit').chmod(0o444)
        for p in sorted(staging.rglob('*'), reverse=True):
            if p.is_dir():
                p.chmod(0o555)
        staging.chmod(0o555)
        staging.rename(release)
    return release


def preflight(commit, tool_commit):
    candidate_config(commit)
    if Path(__file__).resolve() != REPO/'deploy/realtime/linux/roll_checkpoint_recovery.py':
        raise RuntimeError('Git-tracked acceptance tool required')
    if shutil.disk_usage('/var/lib/data-platform').free < 5*1024**3:
        raise RuntimeError('insufficient disk reserve')
    if os.geteuid() != 0 or run(*GIT, 'status', '--porcelain'):
        raise RuntimeError('root and clean acceptance checkout required')
    if run(*GIT, 'rev-parse', 'HEAD') != tool_commit or run(*GIT, 'rev-parse', 'origin/dev') != tool_commit:
        raise RuntimeError('exact pushed tool SHA required')
    run(*GIT, 'merge-base', '--is-ancestor', commit, tool_commit)
    changed = run(*GIT, 'diff', '--name-only', BASE, commit).splitlines()
    if not changed or any(p not in REVIEWED and not p.startswith('realtime/tests/runtime/') for p in changed):
        raise RuntimeError('candidate changes outside recovery-only review')
    if DROPIN.exists() or DROPIN.is_symlink():
        raise RuntimeError('previous rollout exists; inspect instead of overwriting')
    starts = [s[10:] for s in run('systemctl', 'cat', UNIT).splitlines()
              if s.startswith('ExecStart=') and s != 'ExecStart=']
    if starts[-1] != f'{PYTHON} -m realtime.runtime.role_service --role checkpoint-worker':
        raise RuntimeError('unexpected existing checkpoint command')
    if states((UNIT,))[UNIT]['release'] not in {BASE, None}:
        raise RuntimeError('unexpected previous checkpoint release')
    body = metric_text()
    subscription_gate(body)
    if run('systemctl', 'is-active', TIMER) != 'active':
        raise RuntimeError('formal monitoring unavailable')
    if json.loads(Path('/etc/data-platform/realtime/pressure-policy.json').read_text()).get('mode') != 'disabled-production':
        raise RuntimeError('pressure policy changed')
    baseline = states(protected_names())
    if any(s['ActiveState'] != 'active' or int(s['MainPID']) <= 0 for s in baseline.values()):
        raise RuntimeError('protected source/original/raw component unavailable')
    return {'protected': baseline, 'candidate': states((UNIT,)),
            'checkpoint_offset': checkpoint_offset(), 'state_files': len(state_files()),
            'business_changes': changed}


def switch_transaction(protect, stop, backup, install, start, verify, rollback):
    protect()
    attempted = False
    try:
        attempted = True
        stop()
        backup()
        protect()
        install()
        start()
        verify()
        protect()
    except BaseException:
        if attempted:
            rollback()
        raise


def deploy(commit, tool_commit):
    import fcntl
    from websockets.sync.client import connect
    from scripts.verify.probe_original_poller_ws import ROUTES
    now = datetime.now(timezone(timedelta(hours=8)))
    if now.date().isoformat() != '2026-10-13' or not 15 <= now.hour < 20:
        raise RuntimeError('outside this explicitly authorized postclose operation')
    with ExitStack() as locks:
        for path in LOCKS:
            handle = locks.enter_context(open(path, 'a+'))
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        before = preflight(commit, tool_commit)
        build_release(commit)
        root = Path('/var/lib/data-platform/realtime/deployment')/('checkpoint-recovery-'+now.strftime('%Y%m%dT%H%M%S'))
        root.mkdir(mode=0o700)
        names = resident_names()
        if len(names) != 37:
            raise RuntimeError('resident inventory differs from reviewed 37 components')
        all_before = states(names)
        configs = {u: sha(run('systemctl', 'cat', u).encode()) for u in names if u != UNIT}
        frozen = {}
        runtime_links = {str(p): str(p.resolve()) for p in (
            Path('/opt/data-platform/current'), Path('/opt/data-platform/venv-realtime-core'),
            Path('/opt/data-platform/venv-realtime-qmt'))}
        for p in (Path('/etc/data-platform/realtime'), Path('/etc/nginx/conf.d')):
            for f in p.iterdir():
                if f.is_file():
                    frozen[str(f)] = (str(f.resolve()), sha(f.read_bytes()))
        manifest = {'target': commit, 'tool': tool_commit, 'old_release': BASE,
                    'unit': UNIT, 'dropin': str(DROPIN), 'dropin_existed': False,
                    'before': before, 'all_before': all_before, 'configs': configs,
                    'frozen': frozen, 'rollback': 'stop only checkpoint; remove this new drop-in; daemon-reload; start old checkpoint; never rewind data/cursor'}
        manifest['runtime_links'] = runtime_links
        put(root/'manifest.json', json.dumps(manifest, indent=2), 0o600)
        put(root/'old-effective-unit.txt', run('systemctl', 'cat', UNIT), 0o600)
        report = {'passed': False, 'changed_units': [], 'rollback': None,
                  'market_acceptance': 'UNVERIFIED', 'target': commit}
        stop_sessions = Event()
        ready = Queue()
        def hold(route, expected):
            with connect('ws://127.0.0.1:26001'+route+'?symbols=601318.SH', proxy=None,
                         open_timeout=5, close_timeout=1) as ws:
                if json.loads(ws.recv(timeout=5)).get('type') != expected:
                    raise RuntimeError('original first-frame mismatch')
                ready.put(route)
                count = 0
                while not stop_sessions.is_set():
                    try:
                        ws.recv(timeout=1)
                        count += 1
                    except TimeoutError:
                        pass
                return {'route': route, 'connected': True, 'subsequent_frames': count}
        with ThreadPoolExecutor(max_workers=4) as pool:
            sessions = [pool.submit(hold, *r) for r in ROUTES]
            def protect():
                if any(s.done() for s in sessions) or states(protected_names()) != before['protected']:
                    raise RuntimeError('protected process or original WS connection changed')
                if any(sha(run('systemctl', 'cat', u).encode()) != h for u, h in configs.items()):
                    raise RuntimeError('unrelated effective unit configuration changed')
                if any((str(Path(p).resolve()), sha(Path(p).read_bytes())) != value for p, value in frozen.items()):
                    raise RuntimeError('frozen configuration changed')
                if any(str(Path(p).resolve()) != value for p, value in runtime_links.items()):
                    raise RuntimeError('shared runtime changed')
                if run('systemctl', 'is-active', TIMER) != 'active':
                    raise RuntimeError('formal monitoring stopped')
                subscription_gate(metric_text())
            def backup():
                if int(states((UNIT,))[UNIT]['MainPID']) != 0:
                    raise RuntimeError('checkpoint writer not stopped')
                entries = []
                for p in state_files():
                    data = p.read_bytes()
                    relative = p.relative_to('/var/lib/data-platform/realtime')
                    put(root/'state-backup'/relative, data, 0o600)
                    entries.append({'path': str(p), 'bytes': len(data), 'sha256': sha(data)})
                put(root/'state-backup-manifest.json', json.dumps(entries), 0o600)
                put(root/'offset-before.json', json.dumps(checkpoint_offset()), 0o600)
            def install():
                put(DROPIN, candidate_config(commit))
                run('systemctl', 'daemon-reload')
                report['changed_units'] = [UNIT]
            def verify():
                # 2026-10-13 measured 950k durable records / 9 minutes. Remaining
                # backlog is about 1.006M; one bounded 15-minute attempt, not an
                # in-flight extension or unbounded retry. Stop is batch-aware.
                deadline = time.monotonic() + 900
                stable_pid = None
                stable_since = None
                while time.monotonic() < deadline:
                    protect()
                    state = states((UNIT,))[UNIT]
                    if state['ActiveState'] in {'failed', 'inactive'}:
                        raise RuntimeError('candidate exited before readiness')
                    group = run('systemctl', 'show', UNIT, '-P', 'ControlGroup')
                    if group.startswith('/'):
                        base = Path('/sys/fs/cgroup'+group)
                        if int((base/'memory.current').read_text()) > 6*1024**3:
                            raise RuntimeError('checkpoint memory safety budget exceeded')
                    if state['ActiveState'] == 'active' and state['release'] == commit:
                        if stable_pid != state['MainPID']:
                            stable_pid = state['MainPID']
                            stable_since = time.monotonic()
                        if time.monotonic() - stable_since >= 15:
                            offset = checkpoint_offset()
                            if offset['journal_sequence'] < before['checkpoint_offset']['journal_sequence']:
                                raise RuntimeError('checkpoint cursor regressed')
                            report['candidate_after'] = state
                            report['offset_after'] = offset
                            return
                    else:
                        stable_since = None
                        stable_pid = None
                    time.sleep(3)
                raise RuntimeError('bounded candidate readiness deadline exceeded')
            def rollback():
                try:
                    service_action('stop')
                    if DROPIN.exists():
                        DROPIN.unlink()
                    run('systemctl', 'daemon-reload')
                    service_action('start')
                    report['rollback'] = {'configuration_restored': True,
                                          'old_health': 'UNVERIFIED; original recovery defect may persist'}
                except Exception as error:
                    report['rollback'] = {'configuration_restored': False, 'error': str(error)}
            try:
                for _ in ROUTES:
                    ready.get(timeout=10)
                switch_transaction(protect, lambda: service_action('stop'), backup, install,
                                   lambda: service_action('start'), verify, rollback)
                report['passed'] = True
            except Exception as error:
                report['error'] = str(error)
            finally:
                stop_sessions.set()
                report['original_sessions'] = []
                for s in sessions:
                    try:
                        report['original_sessions'].append(s.result(timeout=8))
                    except Exception as error:
                        report['original_sessions'].append({'connected': False, 'error': str(error)})
                report['all_after'] = states(names)
                put(root/'acceptance.json', json.dumps(report, indent=2), 0o600)
        print(json.dumps({'evidence': str(root), 'passed': report['passed'], 'error': report.get('error'), 'rollback': report['rollback']}))
        return 0 if report['passed'] else 1


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--candidate', required=True)
    p.add_argument('--tool-commit', required=True)
    p.add_argument('--execute', action='store_true')
    args = p.parse_args()
    if args.execute:
        return deploy(args.candidate, args.tool_commit)
    print(json.dumps(preflight(args.candidate, args.tool_commit)))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
