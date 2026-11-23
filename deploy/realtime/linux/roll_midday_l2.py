"""One-shot 2026-10-12 L2-only roll. No shared links, gateways or dependencies."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timezone, timedelta
import hashlib
import io
import json
import os
from pathlib import Path
from queue import Queue
import re
import subprocess
import tarfile
from threading import Event
import time
import urllib.request

from deploy.realtime.linux.roll_postclose_derived import run, put, snapshot, subscriptions
from realtime.deployment.scoped_release import worker_start

TARGET = '7f2a230e4f0a56150d4eebb45e243d325ca9031b'
PREVIOUS = '318e571514647260a0c3f257f5c2cb0b8291f436'
UNITS = ('data-platform-realtime-l2-worker-replica.service',
         'data-platform-realtime-l2-worker.service')
REPO = Path('/home/xuanling/data-platform-acceptance')
ETC = Path('/etc/data-platform/realtime')
TIMER = 'data-platform-realtime-long-run-monitor.timer'
GIT = ('git', '--no-optional-locks', '-c', f'safe.directory={REPO}', '-C', str(REPO))


def window(now=None):
    now = now or datetime.now(timezone(timedelta(hours=8)))
    if now.date().isoformat() != '2026-10-12' or not (11*60+30 <= now.hour*60+now.minute < 12*60+15):
        raise RuntimeError('outside authorized lunchtime window')


def restart(unit):
    if unit not in UNITS:
        raise ValueError('only the two L2 workers may restart')
    run('systemctl', 'restart', unit, timeout=120)


def marker_update(current, unit, commit):
    if unit not in UNITS or commit not in (TARGET, PREVIOUS):
        raise ValueError('invalid scoped release update')
    return {**current, unit: commit}


def git_gate(tool_commit):
    if not re.fullmatch('[0-9a-f]{40}', tool_commit):
        raise ValueError('full tool commit required')
    if run(*GIT, 'status', '--porcelain') or run(*GIT, 'rev-parse', 'HEAD') != tool_commit:
        raise RuntimeError('tool checkout not clean and pinned')
    if run(*GIT, 'rev-parse', 'origin/dev') != tool_commit:
        raise RuntimeError('tool checkout not pushed origin/dev')
    if Path(__file__).resolve() != REPO/'deploy/realtime/linux/roll_midday_l2.py':
        raise RuntimeError('run the Git-tracked deployment tool')
    run(*GIT, 'merge-base', '--is-ancestor', TARGET, tool_commit)
    later = run(*GIT, 'diff', '--name-only', TARGET, tool_commit).splitlines()
    allowed = ('deploy/realtime/linux/roll_midday_l2.py',
               'realtime/tests/deployment/test_midday_l2.py')
    if any(p not in allowed and not p.startswith('docs/realtime/') for p in later):
        raise RuntimeError('unreviewed business changes after fixed target')
    business = run(*GIT, 'diff', '--name-only', PREVIOUS, TARGET, '--',
                   'realtime', 'contracts', 'shared', 'pyproject.toml').splitlines()
    reviewed = ('realtime/streaming/l2_fit.py', 'realtime/runtime/live_stages.py')
    if any(p not in reviewed and not p.startswith('realtime/tests/') for p in business):
        raise RuntimeError('candidate differs outside reviewed L2/raw implementation')


def build_release():
    """Extract only the fixed Git object, with no pip, venv or global symlink writes."""
    release = Path('/opt/data-platform/releases')/TARGET
    payload = subprocess.run([*GIT, 'archive', '--format=tar', TARGET],
                             check=True, capture_output=True, timeout=60).stdout
    with tarfile.open(fileobj=io.BytesIO(payload)) as archive:
        members = archive.getmembers()
        for m in members:
            if m.name.startswith('/') or '..' in Path(m.name).parts or not (m.isfile() or m.isdir()):
                raise RuntimeError('unexpected Git archive member')
        if release.exists():
            if (release/'.data-platform-release-commit').read_text().strip() != TARGET:
                raise RuntimeError('existing release marker mismatch')
            for m in members:
                if m.isfile() and (release/m.name).read_bytes() != archive.extractfile(m).read():
                    raise RuntimeError('existing immutable release differs from Git')
            return release
        staging = release.with_name('.midday-'+TARGET)
        staging.mkdir(mode=0o700)  # Fail closed on another or interrupted build.
        for m in members:
            path = staging/m.name
            if m.isdir():
                path.mkdir(parents=True, exist_ok=True)
            else:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(archive.extractfile(m).read())
                path.chmod(0o555 if m.mode & 0o111 else 0o444)
        (staging/'.data-platform-release-commit').write_text(TARGET+'\n')
        (staging/'.data-platform-release-commit').chmod(0o444)
        for p in sorted(staging.rglob('*'), reverse=True):
            if p.is_dir(): p.chmod(0o555)
        staging.chmod(0o555)
        staging.rename(release)
    return release


def metrics():
    with urllib.request.urlopen('http://127.0.0.1:9108/metrics', timeout=4) as response:
        return response.read().decode()


def fresh_worker(unit):
    replica = 'blue-s0-r1' if unit == UNITS[0] else 'blue-s0-r0'
    body = metrics()
    def value(name):
        rows = re.findall(r'^'+name+r'\{([^}]*)\}\s+([0-9.eE+-]+)$', body, re.M)
        values = [float(v) for labels, v in rows if 'role="l2-worker"' in labels and f'replica="{replica}"' in labels]
        if len(values) != 1: raise RuntimeError('missing or duplicate worker telemetry')
        return values[0]
    if value('data_platform_realtime_role_up') != 1 or value('data_platform_realtime_telemetry_age_seconds') > 5:
        raise RuntimeError('worker telemetry not fresh')
    if value('data_platform_realtime_input_gap_total') != 0 or value('data_platform_realtime_output_would_block_total') != 0:
        raise RuntimeError('candidate input/output error')


def monitor_sample():
    p = Path('/var/lib/data-platform/realtime/monitor/evidence/2026-10-12.jsonl')
    with p.open('rb') as handle:
        handle.seek(max(0, p.stat().st_size-200000))
        value = json.loads(handle.read().splitlines()[-1])
    stamp = datetime.fromisoformat(value['observed_at_utc'].replace('Z', '+00:00'))
    if not 0 <= (datetime.now(timezone.utc)-stamp).total_seconds() <= 420:
        raise RuntimeError('formal monitoring evidence stale')
    return value


def protected_counters(body):
    names = ('input_gap_total', 'callback_overflow_total', 'output_would_block_total')
    return {line.split(' ')[0]: float(line.rsplit(' ', 1)[1]) for line in body.splitlines()
            if any(line.startswith('data_platform_realtime_'+name+'{') for name in names)
            and 'role="l2-worker"' not in line}


def resources(names):
    result = {}
    for unit in names:
        group = run('systemctl', 'show', '-P', 'ControlGroup', unit)
        if not group.startswith('/'): raise RuntimeError('missing protected cgroup')
        base = Path('/sys/fs/cgroup'+group)
        result[unit] = {name: (base/name).read_text().strip() for name in
                        ('memory.current', 'memory.max', 'memory.events') if (base/name).exists()}
    return result


def protected_inventory(units):
    from realtime.deployment.native_poller import layout as originals
    from realtime.deployment.stream_isolation import layout as streams
    retained = ('archive-worker', 'bar-worker-replica', 'bar-worker', 'checkpoint-worker',
                'cold-query', 'compat-writer', 'fitted-gateway-replica', 'fitted-gateway',
                'legacy-api-replica', 'legacy-api', 'legacy-factor-api-replica',
                'legacy-factor-api', 'legacy-gateway-replica', 'legacy-gateway',
                'legacy-parquet-writer', 'metrics-worker', 'qmt-datacenter', 'qmt-source',
                'raw-worker', 'ws-gateway-replica', 'ws-gateway')
    required = {f'data-platform-realtime-{role}.service' for role in retained}
    required.update(e['unit'] for e in (*originals(), *streams()))
    if not required.union(UNITS).issubset(units):
        raise RuntimeError('required protected/candidate service missing')
    # The formal monitor is a timer/oneshot, checked separately, not a resident worker.
    return tuple(u for u in units if u not in UNITS)


def roll_steps(protect, switch, verify, rollback):
    """Rollback only attempted candidates; never proceed past a failed replica."""
    changed = []
    try:
        for unit in UNITS:
            window(); protect()
            snapshot(tuple(u for u in UNITS if u != unit))
            changed.append(unit)  # Include partially written configuration in rollback.
            switch(unit); verify(unit); protect()
        return changed
    except BaseException:
        rollback(changed)
        raise


def deploy(tool_commit):
    import fcntl
    from websockets.sync.client import connect
    from scripts.verify.probe_original_poller_ws import ROUTES
    from scripts.verify.probe_isolated_original_ws import check as original_check
    from scripts.verify.probe_isolated_stream_ws import check as stream_check
    from scripts.verify.monitor_realtime_production import _process_release
    if os.geteuid() != 0: raise RuntimeError('root required')
    window(); git_gate(tool_commit)
    locks = ('/run/data-platform-realtime/native-poller-deploy.lock',
             '/run/lock/data-platform-cold-cutover.lock', '/run/lock/data-platform-postclose.lock')
    with ExitStack() as stack:
        for name in locks:
            handle = stack.enter_context(open(name, 'a'))
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if json.loads((ETC/'pressure-policy.json').read_text())['mode'] != 'disabled-production':
            raise RuntimeError('pressure policy changed')
        subscriptions(); original_check(allow_historical_restarts=True); stream_check()
        units = [line.split()[0] for line in run('systemctl', 'list-units', '--type=service',
                 '--state=running', '--no-legend', '--plain', 'data-platform*').splitlines()]
        protected_names = protected_inventory(units)
        before = snapshot(protected_names)
        candidate_before = snapshot(UNITS)
        if any(_process_release(int(s['MainPID'])) != PREVIOUS for s in candidate_before.values()):
            raise RuntimeError('unexpected prior L2 release')
        configs = {u: hashlib.sha256(run('systemctl', 'cat', u).encode()).hexdigest() for u in protected_names}
        files = [p for p in ETC.iterdir() if p.is_file() and p.name != 'hot-role-releases.json']
        files += [Path('/etc/nginx/conf.d/data-platform-stable-26001.conf'),
                  Path('/usr/local/libexec/data-platform-realtime-production-monitor.py')]
        file_state = {str(p): (str(p.resolve()), hashlib.sha256(p.read_bytes()).hexdigest()) for p in files}
        runtime_links = {str(p): str(p.resolve()) for p in (Path('/opt/data-platform/venv-realtime-core'),
                         Path('/opt/data-platform/venv-realtime-qmt'), Path('/opt/data-platform/current'))}
        hot_path = ETC/'hot-role-releases.json'
        hot_before = hot_path.read_bytes(); hot = json.loads(hot_before)
        paths = {u: Path('/etc/systemd/system')/(u+'.d')/'98-scoped-release.conf' for u in UNITS}
        saved = {u: p.read_bytes() if p.exists() else None for u, p in paths.items()}
        if any(p.is_symlink() for p in (*paths.values(), hot_path)):
            raise RuntimeError('scoped files must not be symlinks')
        starts = {}
        for u in UNITS:
            starts[u] = [s[len('ExecStart='):] for s in run('systemctl', 'cat', u).splitlines()
                         if s.startswith('ExecStart=') and s != 'ExecStart='][-1]
            if not starts[u].endswith('--role l2-worker') or PREVIOUS not in starts[u]:
                raise RuntimeError('unexpected L2 command')
            worker_start(starts[u], TARGET)
        root = Path('/var/lib/data-platform/realtime/deployment')/('midday-l2-'+time.strftime('%Y%m%dT%H%M%S'))
        root.mkdir(mode=0o700)
        manifest = {'business_commit': TARGET, 'tool_commit': tool_commit,
                    'before': before, 'candidate_before': candidate_before, 'protected_configs_sha256': configs,
                    'protected_files': file_state, 'runtime_links': runtime_links,
                    'old_releases': {u: PREVIOUS for u in UNITS}, 'effective_commands': starts,
                    'files': {u: {'path': str(paths[u]), 'existed': saved[u] is not None,
                                  'mode': paths[u].stat().st_mode & 0o777 if saved[u] is not None else None}
                              for u in UNITS}}
        for i, u in enumerate(UNITS):
            if saved[u] is not None: put(root/f'worker-{i}.conf', saved[u], 0o600)
        put(root/'hot-role-releases.json', hot_before, 0o600)
        put(root/'manifest.json', json.dumps(manifest, indent=2), 0o600)
        initial_metrics = metrics()
        counters_before = protected_counters(initial_metrics)
        if not counters_before: raise RuntimeError('protected counters missing')
        put(root/'metrics-before.prom', initial_metrics, 0o600)
        put(root/'resources-before.json', json.dumps(resources(protected_names)), 0o600)
        put(root/'monitor-before.json', json.dumps(monitor_sample()), 0o600)
        report = {'passed': False, 'business_commit': TARGET, 'tool_commit': tool_commit,
                  'changed_units': [], 'raw_deployed': False,
                  'raw_deferred_reason': 'live input continues; single writer safe handoff unproven',
                  'live_market_acceptance': 'UNVERIFIED', 'rollback_failures': []}
        build_release()
        stop = Event(); ready = Queue()
        def hold(route, expected):
            try:
                with connect('ws://127.0.0.1:26001'+route+'?symbols=688008.SH', proxy=None,
                             open_timeout=5, close_timeout=1) as ws:
                    if json.loads(ws.recv(timeout=5)).get('type') != expected:
                        raise RuntimeError('original first-frame contract')
                    ready.put(True); count = 0
                    while not stop.is_set():
                        try: ws.recv(timeout=1); count += 1
                        except TimeoutError: pass
                return {'route': route, 'passed': True, 'subsequent_frames': count}
            except Exception as exc:
                ready.put(False)
                return {'route': route, 'passed': False, 'error_type': type(exc).__name__}
        with ThreadPoolExecutor(max_workers=4) as pool:
            sessions = [pool.submit(hold, *r) for r in ROUTES]
            def protect():
                if any(s.done() for s in sessions) or snapshot(protected_names) != before:
                    raise RuntimeError('protected process/session changed')
                if any(hashlib.sha256(run('systemctl','cat',u).encode()).hexdigest() != h for u,h in configs.items()):
                    raise RuntimeError('protected effective configuration changed')
                if any((str(Path(p).resolve()), hashlib.sha256(Path(p).read_bytes()).hexdigest()) != state
                       for p, state in file_state.items()):
                    raise RuntimeError('protected configuration/release changed')
                if any(str(Path(p).resolve()) != value for p,value in runtime_links.items()):
                    raise RuntimeError('shared runtime link changed')
                if run('systemctl', 'is-active', TIMER) != 'active': raise RuntimeError('monitor stopped')
                subscriptions()
                if protected_counters(metrics()) != counters_before:
                    raise RuntimeError('protected error counter changed')
            def switch(unit):
                put(paths[unit], worker_start(starts[unit], TARGET))
                run('systemctl', 'daemon-reload'); restart(unit)
                report['changed_units'].append(unit)
            def verify(unit):
                nonlocal hot
                if _process_release(int(snapshot((unit,))[unit]['MainPID'])) != TARGET:
                    raise RuntimeError('actual candidate release mismatch')
                # READY follows checkpoint recovery; span telemetry flush before checking it.
                time.sleep(16); fresh_worker(unit)
                report.setdefault('recovery_status', {})[unit] = run('systemctl','show','-P','StatusText',unit)
                hot = marker_update(hot, unit, TARGET); put(hot_path, json.dumps(hot))
                stream_check(); print('READY '+unit, flush=True)
            def rollback(changed):
                for unit in reversed(changed):
                    try:
                        if saved[unit] is None: paths[unit].unlink(missing_ok=True)
                        else: put(paths[unit], saved[unit])
                        run('systemctl', 'daemon-reload'); restart(unit)
                        if _process_release(int(snapshot((unit,))[unit]['MainPID'])) != PREVIOUS:
                            raise RuntimeError('rollback release mismatch')
                    except Exception as exc:
                        report['rollback_failures'].append(unit+':'+type(exc).__name__)
                try: put(hot_path, hot_before)
                except Exception as exc: report['rollback_failures'].append('marker:'+type(exc).__name__)
                report['rolled_back'] = True
            changed = []
            try:
                if not all(ready.get(timeout=10) for _ in ROUTES): raise RuntimeError('original WS preflight')
                changed = roll_steps(protect, switch, verify, rollback)
                try:
                    original_check(allow_historical_restarts=True); stream_check(); protect()
                    put(root/'monitor-after.json', json.dumps(monitor_sample()), 0o600)
                    report.update(passed=True, after=snapshot(protected_names),
                                  candidates_after=snapshot(UNITS), sdk_subscriptions=46)
                except BaseException:
                    rollback(changed); raise
            except BaseException as exc:
                report.update(reason=str(exc), error_type=type(exc).__name__)
                if report.get('rolled_back'):
                    try:
                        protect(); original_check(allow_historical_restarts=True); stream_check()
                        report['rollback_protection_verified'] = True
                        report['candidates_after_rollback'] = snapshot(UNITS)
                    except Exception as check_exc:
                        report['rollback_failures'].append('verification:'+type(check_exc).__name__)
            finally:
                stop.set()
                report['held_original_ws'] = [s.result(timeout=8) for s in sessions]
                if not all(s['passed'] for s in report['held_original_ws']):
                    if changed and not report.get('rolled_back'): rollback(changed)
                    report['passed'] = False
                put(root/'metrics-after.prom', metrics(), 0o600)
                put(root/'resources-after.json', json.dumps(resources(protected_names)), 0o600)
                data = json.dumps(report, indent=2, sort_keys=True).encode()
                put(root/'acceptance.json', data, 0o600)
                digest = hashlib.sha256(data).hexdigest()
                put(root/'acceptance.json.sha256', digest+'\n', 0o600)
                print(json.dumps({'passed': report['passed'], 'evidence': str(root/'acceptance.json'),
                                  'sha256': digest, 'reason': report.get('reason'),
                                  'rollback_failures': report['rollback_failures']}), flush=True)
        return 0 if report['passed'] else 1


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tool-commit', required=True)
    raise SystemExit(deploy(parser.parse_args().tool_commit))
