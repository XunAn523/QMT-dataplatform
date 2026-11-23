"""Allowlisted derived-only roll; never stop source, original WS or monitoring.

Run as root from a Git-built release. Cold query has a separate approval gate
and is deliberately excluded. Each changed unit has an exact-file rollback.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
from queue import Queue
import re
import subprocess
import tempfile
from threading import Event
import time
import urllib.request

from realtime.deployment.native_poller import layout as originals
from realtime.deployment.stream_isolation import layout as streams
from realtime.deployment.scoped_release import drain, replace_commit, worker_start

L2_UNITS = ('data-platform-realtime-l2-worker-replica.service',
            'data-platform-realtime-l2-worker.service')
ALLOWED_UNITS = frozenset((*L2_UNITS, *(e['unit'] for e in streams())))
ETC = Path('/etc/data-platform/realtime')
NGINX = Path('/etc/nginx/conf.d/data-platform-stable-26001.conf')
MONITOR = Path('/usr/local/libexec/data-platform-realtime-production-monitor.py')
COMPONENT_PROFILE = ETC/'component-release-profile.json'
TIMER = 'data-platform-realtime-long-run-monitor.timer'
PROBE_SYMBOL = '601318.SH'
EXPECTED_LOGICAL_SUBSCRIPTIONS = 32
EXPECTED_SDK_HANDLES = 22


def run(*args, timeout=45):
    result = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        # Commands may touch private environment files; never dump their output.
        raise RuntimeError('command failed: '+args[0]+':'+str(result.returncode))
    return result.stdout.strip()


def restart(unit):
    if unit not in ALLOWED_UNITS:
        raise ValueError('unit outside derived-only deployment allowlist')
    run('systemctl', 'restart', unit, timeout=180)


def put(path, data, mode=0o644):
    path.parent.mkdir(parents=True, exist_ok=True)
    old = path.stat() if path.exists() else None
    fd, name = tempfile.mkstemp(prefix='.postclose-', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as handle:
            handle.write(data if isinstance(data, bytes) else data.encode())
            handle.flush(); os.fsync(handle.fileno())
        os.chmod(name, (old.st_mode & 0o777) if old else mode)
        if old: os.chown(name, old.st_uid, old.st_gid)
        os.replace(name, path)
    finally:
        if os.path.exists(name): os.unlink(name)


def link(path, target):
    candidate = path.with_name(path.name+'.postclose-link')
    os.symlink(target, candidate)
    try: os.replace(candidate, path)
    finally: candidate.unlink(missing_ok=True)


def snapshot(names):
    result = {}
    for unit in names:
        text = run('systemctl','show',unit,'-p','ActiveState','-p','MainPID','-p','NRestarts',
                   '-p','ExecMainStartTimestampMonotonic')
        value = dict(row.split('=',1) for row in text.splitlines())
        if value['ActiveState'] != 'active' or int(value['MainPID']) <= 0:
            raise RuntimeError('inactive protected/candidate unit: '+unit)
        result[unit] = value
    return result


def subscriptions():
    with urllib.request.urlopen('http://127.0.0.1:9108/metrics', timeout=3) as response:
        text = response.read().decode()
    def total(name):
        values = re.findall(r'^'+re.escape(name)+r'(?:\{[^}]*\})?\s+([0-9.eE+-]+)$', text, re.M)
        if not values: raise RuntimeError('subscription metric missing: '+name)
        return sum(map(float, values))
    logical = total('data_platform_realtime_active_subscription_count')
    handles = total('data_platform_realtime_sdk_subscription_handle_count')
    if logical != EXPECTED_LOGICAL_SUBSCRIPTIONS or handles != EXPECTED_SDK_HANDLES:
        raise RuntimeError('subscription contract mismatch')
    return dict(logical=int(logical), sdk_handles=int(handles))


def configured_release(text):
    commits = set(re.findall(r'/opt/data-platform/releases/([0-9a-f]{40})(?:/|\b)', text))
    if len(commits) != 1: raise RuntimeError('configured stream release is not unique')
    return commits.pop()


def advance_profile(profile, unit, commit):
    if unit not in ALLOWED_UNITS: raise ValueError('profile target outside derived-only allowlist')
    if not re.fullmatch('[0-9a-f]{40}', commit): raise ValueError('full commit required')
    components = dict(profile.get('components', {}))
    if unit not in components: raise ValueError('profile target missing')
    components[unit] = commit
    return {**profile, 'profile_id': 'postclose-derived-'+commit[:12], 'components': components}


def deploy(commit):
    import fcntl
    from websockets.sync.client import connect
    from scripts.verify.probe_original_poller_ws import ROUTES
    from scripts.verify.probe_isolated_original_ws import check as original_check
    from scripts.verify.probe_isolated_stream_ws import check as stream_check, probe
    from scripts.verify.monitor_realtime_production import _process_release, validate_component_releases
    from deploy.realtime.linux.deploy_native_poller_isolation import wait_ready
    if os.geteuid() != 0 or not re.fullmatch('[0-9a-f]{40}', commit):
        raise ValueError('root and full commit required')
    release = Path('/opt/data-platform/releases') / commit
    if not Path(__file__).resolve().is_relative_to(release): raise ValueError('Git release required')
    if (release/'.data-platform-release-commit').read_text().strip() != commit: raise ValueError('release marker mismatch')
    git = ('git','--no-optional-locks','-c','safe.directory=/home/xuanling/data-platform-acceptance',
           '-C','/home/xuanling/data-platform-acceptance')
    if run(*git,'rev-parse','HEAD') != commit or run(*git,'rev-parse','origin/dev') != commit or run(*git,'status','--porcelain'):
        raise RuntimeError('acceptance checkout is not clean and pinned to origin/dev')
    if json.loads((ETC/'pressure-policy.json').read_text()).get('mode') != 'disabled-production':
        raise RuntimeError('production pressure policy must stay disabled')
    dump = run('nginx','-T')
    if re.search(r'^\s*worker_shutdown_timeout\s', dump, re.M):
        raise RuntimeError('graceful reload cannot guarantee held original sessions')
    if run('systemctl','is-active',TIMER) != 'active': raise RuntimeError('formal monitor inactive')
    locks = ('/run/data-platform-realtime/native-poller-deploy.lock',
             '/run/lock/data-platform-cold-cutover.lock', '/run/lock/data-platform-postclose.lock')
    with ExitStack() as stack:
        for path in locks:
            handle = stack.enter_context(open(path,'a'))
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        original_check(allow_historical_restarts=True); stream_check(); subscriptions()
        protected_names = ('data-platform-realtime-qmt-source.service',
                           'data-platform-realtime-qmt-datacenter.service', *(e['unit'] for e in originals()))
        before = snapshot(protected_names)
        original_marker = (ETC/'original-ws-isolation.json').read_bytes()
        hot_marker = ETC/'hot-role-releases.json'
        stream_marker = ETC/'stream-ws-isolation.json'
        hot = json.loads(hot_marker.read_text()); stream = json.loads(stream_marker.read_text())
        component_profile = json.loads(COMPONENT_PROFILE.read_text())
        component_releases = validate_component_releases(component_profile)
        ingress = NGINX.read_bytes()
        paths = [NGINX, MONITOR, hot_marker, stream_marker, COMPONENT_PROFILE]
        worker_paths = {u: Path('/etc/systemd/system')/(u+'.d')/'98-scoped-release.conf' for u in L2_UNITS}
        stream_paths = {e['unit']: Path('/etc/systemd/system')/e['unit'] for e in streams()}
        paths += [*worker_paths.values(), *stream_paths.values()]
        root = Path('/var/lib/data-platform/realtime/deployment')/('postclose-'+time.strftime('%Y%m%dT%H%M%S')+'-'+commit[:12])
        root.mkdir(mode=0o700)
        saved = []
        for index, path in enumerate(paths):
            item = dict(path=str(path), existed=path.exists(), link=os.readlink(path) if path.is_symlink() else None)
            if item['existed']:
                item['mode'] = path.stat().st_mode & 0o777
                put(root/str(index), path.read_bytes(), 0o600)
            saved.append(item)
        put(root/'manifest.json',json.dumps(saved),0o600)
        put(root/'before.json',json.dumps(before),0o600)
        changed = []; ready = Queue(); stop = Event()
        report = dict(commit=commit, passed=False, rollback_directory=str(root), before=before,
                      live_market_acceptance='UNVERIFIED', cold_deployed=False,
                      opening_closing_original_gateway_fix_deployed=False,
                      previous_component_releases={unit: component_releases[unit]
                                                   for unit in sorted(ALLOWED_UNITS)},
                      previous_stream_releases={unit: configured_release(path.read_text())
                                                for unit,path in stream_paths.items()})

        def hold(route, expected):
            try:
                with connect('ws://127.0.0.1:26001'+route+'?symbols='+PROBE_SYMBOL, proxy=None,
                             open_timeout=5, close_timeout=1) as ws:
                    first = json.loads(ws.recv(timeout=5))
                    if first.get('type') != expected: raise RuntimeError('original first-frame contract')
                    ready.put(True); count = 0
                    while not stop.is_set():
                        try: ws.recv(timeout=1); count += 1
                        except TimeoutError: pass
                return dict(route=route, passed=True, subsequent_frames=count)
            except Exception as exc:
                ready.put(False)
                return dict(route=route, passed=False, error_type=type(exc).__name__)

        with ThreadPoolExecutor(max_workers=4) as pool:
            sessions = [pool.submit(hold,*route) for route in ROUTES]
            def protected():
                if any(s.done() for s in sessions) or snapshot(protected_names) != before:
                    raise RuntimeError('protected PID/restart/session changed')
                if (ETC/'original-ws-isolation.json').read_bytes() != original_marker:
                    raise RuntimeError('original release marker changed')
                subscriptions()
            try:
                if not all(ready.get(timeout=10) for _ in ROUTES): raise RuntimeError('original WS preflight')
                # The existing monitor and all alert configuration keep running.
                # New probes distinguish historical restarts; mixed deployment
                # observations are retained and may alert instead of being muted.
                link(MONITOR, release/'scripts/verify/monitor_realtime_production.py')
                for unit in L2_UNITS:
                    protected()
                    peer = next(u for u in L2_UNITS if u != unit); snapshot((peer,))
                    starts = [x[len('ExecStart='):] for x in run('systemctl','cat',unit).splitlines()
                              if x.startswith('ExecStart=') and x != 'ExecStart=']
                    put(worker_paths[unit],worker_start(starts[-1],commit))
                    run('systemctl','daemon-reload'); changed.append(unit); restart(unit)
                    state = snapshot((unit,))[unit]
                    if _process_release(int(state['MainPID'])) != commit: raise RuntimeError('worker release gate')
                    hot[unit] = commit; put(hot_marker,json.dumps(hot)); protected()
                    component_profile = advance_profile(component_profile,unit,commit)
                    validate_component_releases(component_profile)
                    put(COMPONENT_PROFILE,json.dumps(component_profile))
                    print('READY '+unit,flush=True)
                for entry in streams():
                    protected()
                    peer = next(e for e in streams() if e['route'] == entry['route'] and e['unit'] != entry['unit'])
                    probe(peer['port'], peer['route'])
                    put(NGINX, drain(ingress.decode(),entry['port']))
                    run('nginx','-t'); run('systemctl','reload','nginx')
                    path = stream_paths[entry['unit']]
                    definition = path.read_text()
                    put(path,replace_commit(definition,configured_release(definition),commit))
                    run('systemd-analyze','verify',str(path)); run('systemctl','daemon-reload')
                    changed.append(entry['unit']); restart(entry['unit'])
                    wait_ready(entry['port'],commit); probe(entry['port'],entry['route'])
                    component_profile = advance_profile(component_profile,entry['unit'],commit)
                    validate_component_releases(component_profile)
                    put(COMPONENT_PROFILE,json.dumps(component_profile))
                    put(NGINX,ingress); run('nginx','-t'); run('systemctl','reload','nginx')
                    protected(); print('READY '+entry['unit'],flush=True)
                stream['commit'] = commit; put(stream_marker,json.dumps(stream))
                stream_check(); original_check(allow_historical_restarts=True)
                # Span both heartbeat intervals without creating high-rate traffic.
                time.sleep(16); protected()
                if run('systemctl','is-active',TIMER) != 'active': raise RuntimeError('monitor timer changed')
                report.update(passed=True, changed_units=changed, after=snapshot(protected_names),
                              subscriptions=subscriptions(),
                              component_profile_id=component_profile['profile_id'])
            except BaseException as exc:
                failures=[]
                for index,item in enumerate(saved):
                    try:
                        path=Path(item['path'])
                        if item['link']: link(path,item['link'])
                        elif item['existed']:
                            put(path,(root/str(index)).read_bytes(),item['mode'])
                            path.chmod(item['mode'])
                        else: path.unlink(missing_ok=True)
                    except Exception: failures.append('restore:'+item['path'])
                try: run('systemctl','daemon-reload')
                except Exception: failures.append('daemon-reload')
                for unit in reversed(changed):
                    try: restart(unit)
                    except Exception: failures.append('restart:'+unit)
                try:
                    run('nginx','-t');run('systemctl','reload','nginx')
                    protected();stream_check();original_check(allow_historical_restarts=True)
                except Exception: failures.append('rollback-verification')
                report.update(error_type=type(exc).__name__,reason=str(exc),rolled_back=True,rollback_failures=failures)
            finally:
                stop.set()
                report['held_original_ws']=[s.result(timeout=8) for s in sessions]
                report['passed'] = report['passed'] and all(x['passed'] for x in report['held_original_ws'])
                data=json.dumps(report,sort_keys=True,indent=2).encode()
                put(root/'acceptance.json',data,0o600)
                digest=hashlib.sha256(data).hexdigest()
                put(root/'acceptance.json.sha256',digest+'  acceptance.json\n',0o600)
                print(json.dumps(dict(passed=report['passed'],evidence=str(root/'acceptance.json'),sha256=digest,
                                      reason=report.get('reason'),rollback_failures=report.get('rollback_failures',[]))),flush=True)
        return 0 if report['passed'] else 1


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--commit',required=True)
    raise SystemExit(deploy(parser.parse_args().commit))
