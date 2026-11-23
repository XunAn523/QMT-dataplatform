"""One-shot post-close QMT subscription cutover with exact rollback.

Only the single QMT source and, after it is stable, the two legacy HTTP API
replicas may be restarted. The eight original WS gateway units are protected.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
from queue import Queue
import re
import socket
from threading import Event
import time
import urllib.request

from websockets.sync.client import connect

from deploy.realtime.linux.replace_subscriptions_20261012 import (
    SOURCE, RELEASE, ETC, FILES, TIMER, metric_value, metrics,
    owner_check, process_env, source_command,
)
from deploy.realtime.linux.roll_postclose_derived import run, put, snapshot
from deploy.realtime.linux.subscription_watchlist_20261019 import (
    OLD_L1, OLD_L2, OLD_MANIFEST_SHA256, REQUESTED_L2, TARGET_L1,
    TARGET_LOGICAL_SUBSCRIPTIONS, TARGET_SDK_HANDLES, prepare_config,
)
from scripts.verify.monitor_realtime_production import _process_release
from scripts.verify.probe_original_poller_ws import ROUTES


REPO = Path('/home/xuanling/data-platform-acceptance')
REF = 'origin/codex/optimization-20261017-weekend'
API = (
    ('data-platform-realtime-legacy-api-replica.service', 26013),
    ('data-platform-realtime-legacy-api.service', 26011),
)
API_DROPINS = {
    unit: Path('/etc/systemd/system') / (unit + '.d') / '99-subscription-query.conf'
    for unit, _ in API
}
ORIGINAL_UNITS = (
    'data-platform-realtime-legacy-gateway.service',
    'data-platform-realtime-legacy-gateway-replica.service',
    'data-platform-original-l2quote-0.service',
    'data-platform-original-l2quote-1.service',
    'data-platform-original-order-0.service',
    'data-platform-original-order-1.service',
    'data-platform-original-transaction-0.service',
    'data-platform-original-transaction-1.service',
)
PROTECTED_UNITS = (*ORIGINAL_UNITS, 'data-platform-realtime-qmt-datacenter.service')
LOCKS = (
    '/run/data-platform-realtime/native-poller-deploy.lock',
    '/run/lock/data-platform-cold-cutover.lock',
    '/run/lock/data-platform-postclose.lock',
    '/run/data-platform-realtime/qmt-recovery.lock',
)
RESTART_GUARD = Path('/run/systemd/system') / (SOURCE + '.d') / '99-subscription-cutover.conf'
DATACENTER = 'data-platform-realtime-qmt-datacenter.service'
DATACENTER_RELEASE = '9dfeaa0d91ececb6fb00a0c343e8a805d09c9fe6'
DATACENTER_RESTART_GUARD = Path('/run/systemd/system') / (DATACENTER + '.d') / '99-subscription-cutover.conf'
PREVIOUS_FAILED_RUN = Path('/var/lib/data-platform/realtime/deployment/subscriptions-20261019-155159')


def window(now=None):
    now = now or datetime.now(timezone(timedelta(hours=8)))
    if now.date().isoformat() != '2026-10-19' or not 15 <= now.hour < 18:
        raise RuntimeError('outside the approved 2026-10-19 post-close window')


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def checked_api_dropins(saved, new_sha):
    result = {}
    for unit, old in saved.items():
        if unit not in API_DROPINS or old.count(OLD_MANIFEST_SHA256.encode()) != 1:
            raise ValueError('unexpected API subscription binding')
        result[unit] = old.replace(OLD_MANIFEST_SHA256.encode(), new_sha.encode())
    if set(result) != set(API_DROPINS):
        raise ValueError('missing API subscription binding')
    return result


def scope(port, expected):
    with urllib.request.urlopen(
        f'http://127.0.0.1:{port}/api/v1/realtime/subscriptions', timeout=5
    ) as response:
        body = json.load(response)
        if response.headers.get('X-Subscription-Verification') != 'active':
            raise RuntimeError('subscription API lacks active verification')
    if body != expected:
        raise RuntimeError('subscription API scope differs from approved manifest')


def wait_scope(port, expected, protect, timeout=35):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        protect()
        try:
            scope(port, expected)
            return
        except (OSError, RuntimeError, ValueError):
            time.sleep(2)
    raise RuntimeError(f'verified subscription scope unavailable on port {port}')


def source_state():
    text = run('systemctl', 'show', SOURCE, '-p', 'ActiveState', '-p', 'SubState',
               '-p', 'MainPID', '-p', 'NRestarts', '-p', 'Result',
               '-p', 'ExecMainStartTimestampMonotonic')
    return dict(row.split('=', 1) for row in text.splitlines())


def start_source_once(report, phase):
    # Preserve pre-reset generations/counters. Clearing only this unit's start
    # limit is required after failed subscriptions; it is not evidence of repair.
    report.setdefault('source_start_attempts', []).append({
        'phase': phase, 'before_reset': source_state(),
        'at_utc': datetime.now(timezone.utc).isoformat(),
    })
    run('systemctl', 'reset-failed', SOURCE)
    source_command('start')


def port_states_present(text, ports):
    for line in text.splitlines():
        fields = line.split()
        if len(fields) >= 5 and any(
            endpoint.rsplit(':', 1)[-1] in {str(port) for port in ports}
            for endpoint in fields[3:5]
        ):
            return True
    return False


def datacenter_endpoint(pid):
    fields = Path(f'/proc/{pid}/environ').read_bytes().split(b'\0')
    allowed = (b'DATA_PLATFORM_QMT_SDK_HOST=', b'DATA_PLATFORM_QMT_SDK_PORT=')
    values = dict(field.decode().split('=', 1) for field in fields if field.startswith(allowed))
    host = values.get('DATA_PLATFORM_QMT_SDK_HOST')
    port = int(values.get('DATA_PLATFORM_QMT_SDK_PORT', '0'))
    if host not in ('127.0.0.1', '::1', 'localhost') or not 1 <= port < 65535 or port == 58609:
        raise RuntimeError('unapproved datacenter loopback endpoint')
    return host, port


def restart_datacenter_once(report, host, port, protect):
    ports = (58609, port, port + 1)
    if port_states_present(run('ss', '-tnH'), ports):
        raise RuntimeError('datacenter still has a connected consumer; recovery needs review')
    report['datacenter_stop_at_utc'] = datetime.now(timezone.utc).isoformat()
    run('systemctl', 'stop', DATACENTER, timeout=90)
    deadline = time.monotonic() + 180
    quiet_since = None
    while time.monotonic() < deadline:
        protect()
        if port_states_present(run('ss', '-tanH'), ports):
            quiet_since = None
        elif quiet_since is None:
            quiet_since = time.monotonic()
        elif time.monotonic() - quiet_since >= 5:
            break
        time.sleep(0.2)
    else:
        raise RuntimeError('datacenter TCP states did not quiesce')
    run('systemctl', 'reset-failed', DATACENTER)
    run('systemctl', 'start', DATACENTER, '--no-block')
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        protect()
        active = run('systemctl', 'show', DATACENTER, '-p', 'ActiveState', '--value')
        if active == 'failed':
            raise RuntimeError('datacenter startup failed')
        if active == 'active':
            try:
                with socket.create_connection((host, port), timeout=1):
                    pass
                state = snapshot((DATACENTER,))[DATACENTER]
                if _process_release(int(state['MainPID'])) != DATACENTER_RELEASE:
                    raise RuntimeError('datacenter release changed')
                report['datacenter_after'] = state
                return state
            except OSError:
                pass
        time.sleep(1)
    raise RuntimeError('datacenter loopback listener did not become ready')


def wait_source(expected_hash, counts, old_pid, old_restarts, protect, timeout=120):
    deadline = time.monotonic() + timeout
    stable_pid = None
    stable_since = None
    while time.monotonic() < deadline:
        protect()
        lifecycle = source_state()
        if lifecycle.get('ActiveState') == 'failed':
            raise RuntimeError('source startup failed: ' + lifecycle.get('Result', 'unknown'))
        try:
            state = snapshot((SOURCE,))[SOURCE]
            pid, env = process_env()
            body = metrics()
            good = (
                pid != old_pid
                and _process_release(int(pid)) == RELEASE
                and env.get('DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256') == expected_hash
                and state['NRestarts'] == old_restarts
                and metric_value(body, 'role_up') == 1
                and metric_value(body, 'telemetry_age_seconds') < 5
                and metric_value(body, 'active_subscription_count') == counts[0]
                and metric_value(body, 'sdk_subscription_handle_count') == counts[1]
            )
            if good and stable_pid == pid and stable_since is not None and time.monotonic() - stable_since >= 20:
                owner_check('active')
                return state, body
            if not good or stable_pid != pid:
                stable_since = time.monotonic() if good else None
            stable_pid = pid if good else None
        except (RuntimeError, FileNotFoundError, ProcessLookupError, ValueError):
            stable_pid = None
        time.sleep(2)
    raise RuntimeError('source failed stable subscription verification')


def hold_original(route, expected, stop, ready):
    try:
        with connect(
            'ws://127.0.0.1:26001' + route + '?symbols=601318.SH',
            proxy=None, open_timeout=5, close_timeout=1, max_queue=4,
        ) as ws:
            first = json.loads(ws.recv(timeout=5))
            if first.get('type') != expected:
                raise RuntimeError('original WS first-frame contract mismatch')
            ready.put(True)
            frames = 0
            while not stop.is_set():
                try:
                    ws.recv(timeout=1)
                    frames += 1
                except TimeoutError:
                    pass
            return {'route': route, 'passed': True, 'frames': frames}
    except Exception as error:
        ready.put(False)
        return {'route': route, 'passed': False, 'error_type': type(error).__name__}


def deploy(commit, recover_failed_source=False, recover_datacenter=False):
    import fcntl

    if os.geteuid() != 0 or not re.fullmatch(r'[0-9a-f]{40}', commit):
        raise ValueError('root and pinned full Git SHA required')
    window()
    if recover_datacenter and not recover_failed_source:
        raise ValueError('datacenter recovery requires the explicit failed-source mode')
    git = ('git', '-c', f'safe.directory={REPO}', '-C', str(REPO))
    if (
        run(*git, 'status', '--porcelain')
        or run(*git, 'rev-parse', 'HEAD') != commit
        or run(*git, 'rev-parse', REF) != commit
        or Path(__file__).resolve() != REPO / 'deploy/realtime/linux/deploy_subscription_watchlist_20261019.py'
    ):
        raise RuntimeError('deployment tool is not a clean pushed pinned checkout')
    with ExitStack() as stack:
        for name in LOCKS:
            lock = stack.enter_context(open(name, 'a'))
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if run('systemctl', 'show', 'data-platform-realtime-qmt-recovery.service',
               '-p', 'ActiveState', '--value') not in ('inactive', 'failed'):
            raise RuntimeError('QMT recovery is already active')
        if json.loads((ETC / 'pressure-policy.json').read_text())['mode'] != 'disabled-production':
            raise RuntimeError('pressure policy is not disabled-production')
        paths = {name: ETC / name for name in FILES}
        paths.update({f'api-{unit}': path for unit, path in API_DROPINS.items()})
        if any(path.is_symlink() or not path.is_file() for path in paths.values()):
            raise RuntimeError('all scoped configuration paths must be regular files')
        saved = {name: path.read_bytes() for name, path in paths.items()}
        source_new, sha = prepare_config(
            {name: saved[name] for name in FILES},
            approved_at_utc=datetime.now(timezone.utc).isoformat(),
        )
        api_new = checked_api_dropins(
            {unit: saved[f'api-{unit}'] for unit, _ in API}, sha
        )
        source_before = source_state()
        old_pid = source_before['MainPID']
        before_metrics = metrics()
        if recover_failed_source:
            if source_before['ActiveState'] not in ('failed', 'inactive') or old_pid != '0':
                raise RuntimeError('failed-source recovery requires a stopped source')
            if RELEASE not in run('systemctl', 'cat', SOURCE):
                raise RuntimeError('source release differs from frozen baseline')
            prior = json.loads((PREVIOUS_FAILED_RUN / 'manifest.json').read_text())
            if snapshot(PROTECTED_UNITS) != prior['protected_before']:
                raise RuntimeError('protected original WS/datacenter changed since failed cutover')
            owner_check('free')
        else:
            old_pid, env = process_env()
            if (
                source_before['ActiveState'] != 'active'
                or _process_release(int(old_pid)) != RELEASE
                or env.get('DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256') != OLD_MANIFEST_SHA256
                or metric_value(before_metrics, 'active_subscription_count') != 32
                or metric_value(before_metrics, 'sdk_subscription_handle_count') != 22
            ):
                raise RuntimeError('QMT source differs from the frozen baseline')
            owner_check('active')
        run('/usr/local/libexec/data-platform-realtime-production-legacy-guard')
        if run('systemctl', 'is-active', TIMER) != 'active':
            raise RuntimeError('formal monitoring timer is inactive')
        all_running = [line.split()[0] for line in run(
            'systemctl', 'list-units', '--type=service', '--state=running',
            '--no-legend', '--plain', 'data-platform*',
        ).splitlines()]
        if len(all_running) != (36 if recover_failed_source else 37) or not set(PROTECTED_UNITS).issubset(all_running):
            raise RuntimeError('resident service inventory differs from baseline')
        protected_units = ORIGINAL_UNITS if recover_datacenter else PROTECTED_UNITS
        datacenter_before = snapshot((DATACENTER,))[DATACENTER]
        if _process_release(int(datacenter_before['MainPID'])) != DATACENTER_RELEASE:
            raise RuntimeError('datacenter release differs from recovery baseline')
        endpoint = datacenter_endpoint(datacenter_before['MainPID']) if recover_datacenter else None
        protected = snapshot(protected_units)
        unit_text = {unit: digest(run('systemctl', 'cat', unit).encode()) for unit in protected_units}
        shared = {path: str(Path(path).resolve()) for path in (
            '/opt/data-platform/current', '/opt/data-platform/venv-realtime-qmt',
            '/opt/data-platform/venv-realtime-core',
        )}
        root = Path('/var/lib/data-platform/realtime/deployment') / (
            'subscriptions-20261019-' + datetime.now().strftime('%H%M%S')
        )
        root.mkdir(mode=0o700)
        for name, raw in saved.items():
            put(root / ('backup-' + name), raw, 0o600)
        put(root / 'new-manifest.json', source_new['qmt-subscriptions.json'], 0o600)
        put(root / 'manifest.json', json.dumps({
            'tool_commit': commit, 'old_manifest_sha256': OLD_MANIFEST_SHA256,
            'new_manifest_sha256': sha, 'l1': TARGET_L1, 'l2': REQUESTED_L2,
            'source_before': source_before, 'protected_before': protected,
            'datacenter_before': datacenter_before,
            'protected_unit_sha256': unit_text, 'shared_links': shared,
            'api_before': snapshot(tuple(unit for unit, _ in API)),
        }, indent=2), 0o600)
        put(root / 'metrics-before.prom', before_metrics, 0o600)
        guards = {SOURCE: RESTART_GUARD}
        if recover_datacenter:
            guards[DATACENTER] = DATACENTER_RESTART_GUARD
        if any(path.exists() or path.is_symlink() for path in guards.values()):
            raise RuntimeError('another runtime source restart guard exists')
        previous_restart_policy = run('systemctl', 'show', SOURCE, '-p', 'Restart', '--value')
        restart_policies = {unit: run('systemctl', 'show', unit, '-p', 'Restart', '--value') for unit in guards}
        report = {'passed': False, 'tool_commit': commit, 'new_manifest_sha256': sha,
                  'market_data_after_close': 'UNVERIFIED', 'rollback_performed': False,
                  'changed_units': [], 'source_before': source_before,
                  'recover_failed_source': recover_failed_source,
                  'recover_datacenter': recover_datacenter,
                  'previous_restart_policy': previous_restart_policy}
        stop_hold, ready = Event(), Queue()
        datacenter_after_recovery = None

        def protect():
            if snapshot(protected_units) != protected:
                raise RuntimeError('protected source-adjacent or original WS unit changed')
            if datacenter_after_recovery is not None and snapshot((DATACENTER,))[DATACENTER] != datacenter_after_recovery:
                raise RuntimeError('datacenter changed again after its planned recovery')
            if any(digest(run('systemctl', 'cat', unit).encode()) != value
                   for unit, value in unit_text.items()):
                raise RuntimeError('protected unit configuration changed')
            if any(str(Path(path).resolve()) != target for path, target in shared.items()):
                raise RuntimeError('shared runtime or release symlink changed')
            if run('systemctl', 'is-active', TIMER) != 'active':
                raise RuntimeError('formal monitor timer stopped')

        def restart_api(unit, port, expected):
            run('systemctl', 'restart', unit, timeout=90)
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                protect()
                try:
                    snapshot((unit,))
                    scope(port, expected)
                    return
                except (RuntimeError, OSError, ValueError):
                    time.sleep(2)
            raise RuntimeError('API failed verified subscription query: ' + unit)

        with ThreadPoolExecutor(max_workers=4) as pool:
            sessions = [pool.submit(hold_original, route, frame, stop_hold, ready)
                        for route, frame in ROUTES]
            source_touched = False
            guards_created = []
            api_touched = []
            try:
                if not all(ready.get(timeout=10) for _ in ROUTES):
                    raise RuntimeError('original WS first-frame precheck failed')
                if any(session.done() for session in sessions):
                    raise RuntimeError('original WS connection ended before cutover')
                protect()
                window()
                source_touched = True
                report['changed_units'].append(SOURCE)
                source_command('stop')
                if run('systemctl', 'show', SOURCE, '-p', 'MainPID', '--value') != '0':
                    raise RuntimeError('source did not stop')
                owner_check('free')
                for unit, path in guards.items():
                    put(path, '[Service]\nRestart=no\n', 0o644)
                    guards_created.append(path)
                run('systemctl', 'daemon-reload')
                if any(run('systemctl', 'show', unit, '-p', 'Restart', '--value') != 'no' for unit in guards):
                    raise RuntimeError('source restart guard did not become effective')
                protect()
                window()
                if recover_datacenter:
                    report['changed_units'].append(DATACENTER)
                    datacenter_after_recovery = restart_datacenter_once(report, *endpoint, protect)
                for name, raw in source_new.items():
                    put(paths[name], raw)
                start_source_once(report, 'candidate')
                state, _ = wait_source(sha, (TARGET_LOGICAL_SUBSCRIPTIONS, TARGET_SDK_HANDLES), old_pid,
                                       '0', protect)
                report['source_after'] = state
                for unit, port in API:
                    put(API_DROPINS[unit], api_new[unit])
                    api_touched.append((unit, port))
                    report['changed_units'].append(unit)
                    run('systemctl', 'daemon-reload')
                    restart_api(unit, port, {'l1': list(TARGET_L1), 'l2': list(REQUESTED_L2)})
                wait_scope(26001, {'l1': list(TARGET_L1), 'l2': list(REQUESTED_L2)}, protect)
                protect()
                if any(session.done() for session in sessions):
                    raise RuntimeError('original WS disconnected during cutover')
                stop_hold.set()
                held = [session.result(timeout=8) for session in sessions]
                if not all(item['passed'] for item in held):
                    raise RuntimeError('original WS hold failed during cutover')
                report['original_ws'] = held
                report['passed'] = True
            except BaseException as error:
                report['error_type'] = type(error).__name__
                report['error'] = str(error)
                if source_touched:
                    report['rollback_performed'] = True
                    try:
                        # Restore exact API files first, then old source scope.
                        for unit, port in reversed(api_touched):
                            put(API_DROPINS[unit], saved[f'api-{unit}'])
                        if api_touched:
                            run('systemctl', 'daemon-reload')
                            for unit, port in reversed(api_touched):
                                run('systemctl', 'restart', unit, timeout=90)
                        source_command('stop')
                        for name in FILES:
                            put(paths[name], saved[name])
                        report['configuration_restored'] = True
                        if recover_datacenter and run(
                            'systemctl', 'show', DATACENTER, '-p', 'ActiveState', '--value'
                        ) != 'active':
                            raise RuntimeError('datacenter unavailable after recovery; source not retried')
                        start_source_once(report, 'rollback')
                        rollback_state, _ = wait_source(
                            OLD_MANIFEST_SHA256, (32, 22), old_pid,
                            '0', protect,
                        )
                        report['rollback_source_after'] = rollback_state
                        for unit, port in API:
                            wait_scope(port, {'l1': list(OLD_L1), 'l2': list(OLD_L2)}, protect)
                        report['rollback_verified'] = True
                    except BaseException as rollback_error:
                        report['rollback_error_type'] = type(rollback_error).__name__
                        report['rollback_error'] = str(rollback_error)
                        raise RuntimeError('subscription cutover and rollback both failed') from rollback_error
                raise
            finally:
                stop_hold.set()
                if 'original_ws' not in report:
                    report['original_ws'] = [session.result(timeout=8) for session in sessions]
                report['finished_at_utc'] = datetime.now(timezone.utc).isoformat()
                report['source_final'] = source_state()
                if guards_created:
                    for path in guards_created:
                        path.unlink()
                    run('systemctl', 'daemon-reload')
                    report['restart_policy_restored'] = (
                        all(run('systemctl', 'show', unit, '-p', 'Restart', '--value') == policy
                            for unit, policy in restart_policies.items())
                    )
                put(root / 'acceptance.json', json.dumps(report, indent=2), 0o600)
                try:
                    put(root / 'metrics-after.prom', metrics(), 0o600)
                except BaseException as evidence_error:
                    report['metrics_after_error_type'] = type(evidence_error).__name__
                    put(root / 'acceptance.json', json.dumps(report, indent=2), 0o600)
                print(json.dumps({'evidence': str(root), **report}), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tool-commit', required=True)
    parser.add_argument('--recover-failed-source', action='store_true')
    parser.add_argument('--recover-datacenter', action='store_true')
    args = parser.parse_args()
    deploy(args.tool_commit, recover_failed_source=args.recover_failed_source,
           recover_datacenter=args.recover_datacenter)
