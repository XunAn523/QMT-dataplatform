"""Scoped Git-only update of installed WS pairs, hot workers and one QMT source.

Keeps vendor datacenter, cold writers, HTTP services and old rollback gateways
running. Real callback capacity acceptance is explicitly deferred by operator.
"""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time
import urllib.request

from deploy.realtime.linux.deploy_native_poller_isolation import (
    command, wait_ready, SOURCE, SOURCE_ENV, SOURCE_ENABLE, SOURCE_DROPIN,
    MARKER, MONITOR, TIMER, MONITOR_UNIT, NGINX, QMT,
)
from realtime.deployment.native_poller import layout as originals, render_source_enable
from realtime.deployment.stream_isolation import layout as streams
from realtime.deployment.scoped_release import replace_commit, drain, worker_start
from scripts.verify.probe_original_poller_ws import _probe, ROUTES
from scripts.verify.probe_isolated_original_ws import check as original_check
from scripts.verify.probe_isolated_stream_ws import check as stream_check, probe
from scripts.verify.monitor_realtime_production import (
    _unit_snapshot, _process_release, HOT_ROLE_RELEASE_MARKER, HOT_ROLE_UNITS,
)

STREAM_MARKER = Path('/etc/data-platform/realtime/stream-ws-isolation.json')


def write(path, data):
    """Atomic replacement preserving ownership/mode, including private env files."""
    path.parent.mkdir(parents=True, exist_ok=True)
    previous = path.stat() if path.exists() else None
    temporary = path.with_name(path.name+'.scoped-candidate')
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, 'wb') as handle:
            handle.write(data if isinstance(data, bytes) else data.encode())
            handle.flush(); os.fsync(handle.fileno())
        if previous:
            os.chown(temporary, previous.st_uid, previous.st_gid)
            temporary.chmod(previous.st_mode & 0o777)
        else:
            temporary.chmod(0o644)
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def state(unit):
    return dict(line.split('=', 1) for line in command('systemctl', 'show', unit,
                '-p', 'MainPID', '-p', 'ActiveState', '-p', 'NRestarts').splitlines())


def ready(unit, commit):
    s = state(unit)
    assert s['ActiveState'] == 'active' and s['NRestarts'] == '0', unit
    assert _process_release(int(s['MainPID'])) == commit, unit


def subscriptions():
    for _ in range(90):
        with urllib.request.urlopen('http://127.0.0.1:9108/metrics', timeout=3) as response:
            data = response.read().decode()
        counts = re.findall(r'^data_platform_realtime_active_subscription_count(?:\{[^}]*\})?\s+([0-9.eE+-]+)$', data, re.M)
        if sum(map(float, counts)) == 46:
            return
        time.sleep(1)
    raise RuntimeError('46 subscriptions not restored')


def deploy(commit):
    assert os.geteuid() == 0 and re.fullmatch('[0-9a-f]{40}', commit)
    release = Path('/opt/data-platform/releases') / commit
    assert Path(__file__).resolve().is_relative_to(release)
    assert (release/'.data-platform-release-commit').read_text().strip() == commit
    # Root with a private umask must not refresh/reown the user's Git index.
    git = ('git', '--no-optional-locks', '-c', 'safe.directory=/home/xuanling/data-platform-acceptance',
           '-C', '/home/xuanling/data-platform-acceptance')
    assert command(*git, 'rev-parse', 'HEAD') == command(*git, 'rev-parse', 'origin/dev') == commit
    assert not command(*git, 'status', '--porcelain')
    lock = open('/run/data-platform-realtime/native-poller-deploy.lock', 'a')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    original_check(); stream_check(); subscriptions()
    command('systemctl', 'start', MONITOR_UNIT, timeout=180)
    assert command('systemctl', 'show', '-P', 'Result', MONITOR_UNIT) == 'success'
    old_original = json.loads(MARKER.read_text())
    old_stream = json.loads(STREAM_MARKER.read_text())
    original_commit = old_original.get('gateway_commit', old_original['commit'])
    entries = [*originals(), *streams()]
    workers = sorted(HOT_ROLE_UNITS, key=lambda u: ('raw-worker' in u, '-replica' not in u, u))
    unit_paths = [Path('/etc/systemd/system')/e['unit'] for e in entries]
    worker_paths = [Path('/etc/systemd/system')/(u+'.d')/'98-scoped-release.conf' for u in workers]
    # Preserve exact effective worker ExecStart, including any existing replica arguments.
    worker_commands = {}
    for unit in workers:
        starts = [line[len('ExecStart='):] for line in command('systemctl', 'cat', unit).splitlines()
                  if line.startswith('ExecStart=') and line != 'ExecStart=']
        assert starts and 'realtime.runtime.role_service --role ' in starts[-1]
        worker_commands[unit] = worker_start(starts[-1], commit)
    protected = {u: s['MainPID'] for u, s in _unit_snapshot().items()
                 if u not in HOT_ROLE_UNITS and u != SOURCE}
    assert all(int(pid) > 0 for pid in protected.values())
    source_pid = state(SOURCE)['MainPID']
    source_env = dict(x.decode().split('=', 1) for x in Path(f'/proc/{source_pid}/environ').read_bytes().split(b'\0') if b'=' in x)
    assert source_env['DATA_PLATFORM_QMT_PRODUCTION_ENABLE_MARKER'] == str(SOURCE_ENABLE)
    ingress = NGINX.read_bytes()
    files = [MARKER, STREAM_MARKER, MONITOR, NGINX, SOURCE_ENV, SOURCE_ENABLE,
             SOURCE_DROPIN, HOT_ROLE_RELEASE_MARKER, *unit_paths, *worker_paths]
    backup = Path('/var/lib/data-platform/realtime/deployment/scoped-roll')/(time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())+'-'+commit[:12])
    backup.mkdir(parents=True, mode=0o700)
    existed = [p.exists() for p in files]
    for i, path in enumerate(files):
        if existed[i]: shutil.copy2(path, backup/str(i))
    (backup/'manifest.json').write_text(json.dumps({'files': list(map(str, files)), 'existed': existed, 'commit': commit}))
    timer_active = command('systemctl', 'show', '-P', 'ActiveState', TIMER) == 'active'
    changed = []
    try:
        if timer_active: command('systemctl', 'stop', TIMER)
        for _ in range(120):
            if command('systemctl', 'show', '-P', 'ActiveState', MONITOR_UNIT) not in {'active', 'activating'}: break
            time.sleep(.5)
        else: raise RuntimeError('monitor still executing')
        # Configuration-only source check does not open a second SDK connection.
        write(SOURCE_ENABLE, render_source_enable(SOURCE_ENABLE.read_text(), commit))
        candidate_env = {**source_env, 'PYTHONPATH': str(release), 'DATA_PLATFORM_REALTIME_RELEASE_COMMIT': commit}
        subprocess.run([QMT, '-m', 'realtime.runtime.linux_l2_source', '--check'],
                       env=candidate_env, capture_output=True, check=True, timeout=45)
        for entry, path in zip(entries, unit_paths):
            peer = next(e for e in entries if e['route'] == entry['route'] and e['unit'] != entry['unit'])
            if entry in originals():
                _probe('127.0.0.1', peer['port'], '688008.SH', peer['route'], dict(ROUTES)[peer['route']], strict=True)
                previous = original_commit
            else:
                probe(peer['port'], peer['route']); previous = old_stream['commit']
            write(NGINX, drain(ingress.decode(), entry['port']))
            command('nginx', '-t'); command('systemctl', 'reload', 'nginx')
            time.sleep(.5)
            write(path, replace_commit(path.read_text(), previous, commit))
            command('systemd-analyze', 'verify', str(path)); command('systemctl', 'daemon-reload')
            changed.append(entry['unit']); command('systemctl', 'restart', entry['unit'], timeout=180)
            wait_ready(entry['port'], commit); ready(entry['unit'], commit)
            if entry in originals():
                _probe('127.0.0.1', entry['port'], '688008.SH', entry['route'], dict(ROUTES)[entry['route']], strict=True)
            else: probe(entry['port'], entry['route'])
            write(NGINX, ingress); command('nginx', '-t'); command('systemctl', 'reload', 'nginx')
            print('READY '+entry['unit'], flush=True)
        for unit, path in zip(workers, worker_paths):
            # ExecStart env wins over the unchanged core.env baseline.
            write(path, worker_commands[unit])
            command('systemctl', 'daemon-reload'); changed.append(unit)
            command('systemctl', 'restart', unit, timeout=660); ready(unit, commit)
            print('READY '+unit, flush=True)
        # Source last, once; datacenter and all gateway PIDs stay running.
        gateway_pids = {e['unit']: state(e['unit'])['MainPID'] for e in entries}
        for path in (SOURCE_ENV, SOURCE_DROPIN):
            write(path, replace_commit(path.read_text(), old_original['commit'], commit))
        command('systemctl', 'daemon-reload'); changed.append(SOURCE)
        command('systemctl', 'restart', SOURCE, timeout=660); ready(SOURCE, commit); subscriptions()
        assert all(state(u)['MainPID'] == pid for u, pid in gateway_pids.items())
        old_original.update(commit=commit, gateway_commit=commit)
        old_stream.update(commit=commit)
        write(MARKER, json.dumps(old_original)); write(STREAM_MARKER, json.dumps(old_stream))
        write(HOT_ROLE_RELEASE_MARKER, json.dumps({u: commit for u in workers}))
        write(MONITOR, (release/'scripts/verify/monitor_realtime_production.py').read_bytes())
        original_check(); stream_check()
        for route, expected in ROUTES:
            _probe('192.168.251.1', 26001, '688008.SH', route, expected, strict=True)
        for unit, pid in protected.items():
            assert state(unit)['MainPID'] == str(pid), 'protected PID changed: '+unit
        command('systemctl', 'start', MONITOR_UNIT, timeout=180)
        assert command('systemctl', 'show', '-P', 'Result', MONITOR_UNIT) == 'success'
        evidence = dict(deployment_passed=True, commit=commit, changed_units=changed,
            protected_pids_unchanged=protected, sdk_subscriptions=46,
            source_restart_gateway_pids_unchanged=gateway_pids, rollback_directory=str(backup),
            real_callback_acceptance='deferred_to_next_trading_session_by_user',
            five_times_capacity_passed=False, high_load_recovery_passed=False,
            existing_connections_may_reconnect=True)
        data = json.dumps(evidence, sort_keys=True, indent=2).encode()
        (backup/'acceptance.json').write_bytes(data)
        digest = hashlib.sha256(data).hexdigest()
        (backup/'acceptance.json.sha256').write_text(digest+'  acceptance.json\n')
        print(json.dumps({'deployment_passed': True, 'commit': commit, 'evidence': str(backup/'acceptance.json'), 'sha256': digest}), flush=True)
    except BaseException as exc:
        failures = []
        for i, path in enumerate(files):
            try:
                if existed[i]: shutil.copy2(backup/str(i), path)
                else: path.unlink(missing_ok=True)
            except Exception: failures.append('restore:'+str(path))
        for args in [('systemctl', 'daemon-reload'), *[('systemctl', 'restart', u) for u in changed],
                     ('nginx', '-t'), ('systemctl', 'reload', 'nginx')]:
            try: command(*args, timeout=660)
            except Exception: failures.append(':'.join(args))
        try:
            original_check(); stream_check(); subscriptions()
            command('systemctl', 'start', MONITOR_UNIT, timeout=180)
        except Exception: failures.append('rollback-verification')
        print(json.dumps({'deployment_passed': False, 'error_type': type(exc).__name__,
                          'rollback_failures': failures, 'backup': str(backup)}), flush=True)
        raise
    finally:
        if timer_active: command('systemctl', 'start', TIMER)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(); parser.add_argument('--commit', required=True)
    deploy(parser.parse_args().commit)
