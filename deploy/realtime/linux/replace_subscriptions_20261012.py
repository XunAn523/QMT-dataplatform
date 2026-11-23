"""One-shot approved source-only subscription replacement; no SDK in this tool."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from copy import deepcopy
from datetime import datetime, timezone, timedelta
import hashlib
import json
import os
from pathlib import Path
from queue import Queue
import re
from threading import Event
import time
import urllib.request

from deploy.realtime.linux.roll_postclose_derived import run, put, snapshot
from deploy.realtime.linux.roll_midday_l2 import metrics, monitor_sample, resources
from realtime.poller_owner.replay_callback_adapter import (
    subscription_config_hash, validate_subscription_parity_manifest,
)

SOURCE = 'data-platform-realtime-qmt-source.service'
RELEASE = 'fd9c65b3f68ee621cf9b0f616e68f2a35473a93d'
OLD_HASH = '3e6ad763094bb5c23205d7969fff0cfc6ef391381c2e675d24a08823e354853f'
ETC = Path('/etc/data-platform/realtime')
REPO = Path('/home/xuanling/data-platform-acceptance')
FILES = ('qmt-subscriptions.json', 'qmt.env', 'legacy-source-approved',
         'qmt-production-enabled', 'qmt-production-enabled-native')
L1 = ('601318.SH', '600900.SH', '920189.BJ', '603601.SH', '300342.SZ',
      '920029.BJ', '920181.BJ', '920161.BJ', '688126.SH', '688449.SH', '688981.SH')
L2 = tuple(s for s in L1 if not s.endswith('.BJ'))
TIMER = 'data-platform-realtime-long-run-monitor.timer'


def window(now=None):
    now = now or datetime.now(timezone(timedelta(hours=8)))
    if now.date().isoformat() != '2026-10-12' or not 15 <= now.hour < 18:
        raise RuntimeError('outside approved postclose date/window')


def digest(value):
    return hashlib.sha256(value).hexdigest()


def make_manifest(previous):
    errors = validate_subscription_parity_manifest(previous)
    if errors:
        raise ValueError('invalid previous manifest')
    document = deepcopy(previous)
    document.update(manifest_id='qmt-linux-watchlist-20261012-v1',
                    approval_reference='conversation-20261012-explicit-source-restart',
                    approved_at_utc=datetime.now(timezone.utc).isoformat())
    for item in document['subscriptions']:
        symbols = L1 if item['lane'] == 'l1tick' else L2
        item['symbols'] = list(symbols)
        item['markets'] = sorted({s.split('.')[1] for s in symbols})
    # Hash the explicit requested scope export, not an invented vendor export.
    document['source_config_export_sha256'] = digest(json.dumps(
        {'l1': L1, 'l2': L2}, sort_keys=True, separators=(',', ':')).encode())
    document['subscription_config_hash'] = subscription_config_hash(document)
    if validate_subscription_parity_manifest(document):
        raise ValueError('invalid new manifest')
    return (json.dumps(document, indent=2, sort_keys=True)+'\n').encode()


def prepare(saved):
    if set(saved) != set(FILES) or digest(saved[FILES[0]]) != OLD_HASH:
        raise ValueError('unexpected source configuration baseline')
    new = {FILES[0]: make_manifest(json.loads(saved[FILES[0]]))}
    sha = digest(new[FILES[0]])
    for name in FILES[1:]:
        if saved[name].count(OLD_HASH.encode()) != 1:
            raise ValueError('missing or duplicate manifest hash: '+name)
        new[name] = saved[name].replace(OLD_HASH.encode(), sha.encode())
    return new, sha


def source_command(action):
    if action not in ('stop', 'start'):
        raise ValueError('only source stop/start allowed')
    args = ('systemctl', action, SOURCE)
    run(*args, *(('--no-block',) if action == 'start' else ()), timeout=90)


def transaction(stop, apply, start, verify, restore):
    """Any partial apply or failed start restores all exact backups, then old source."""
    try:
        stop(); apply(); start(); verify(False)
    except BaseException:
        stop(); restore(); start(); verify(True)
        raise


def metric_value(body, suffix):
    rows = re.findall(r'^data_platform_realtime_'+suffix+r'\{([^}]*)\}\s+([0-9.eE+-]+)$', body, re.M)
    values = [float(v) for labels, v in rows if 'role="qmt-source"' in labels]
    if len(values) != 1:
        raise RuntimeError('missing/duplicate source series: '+suffix)
    return values[0]


def process_env():
    pid = run('systemctl', 'show', SOURCE, '-p', 'MainPID', '--value')
    return pid, dict(row.split('=', 1) for row in Path('/proc/'+pid+'/environ').read_bytes().decode().split('\0') if '=' in row)


def owner_check(expect):
    # The existing QMT venv owns psycopg; this probe imports only the control plane, not SDK.
    run('/opt/data-platform/venv-realtime-qmt/bin/python', '-m', 'scripts.verify.verify_qmt_owner_guard',
        '--dsn-file', str(ETC/'credentials/control-plane-dsn'),
        '--source-profile-ref', 'qmt-linux-prod-retained-v1', '--expect-'+expect)


def deploy(commit):
    import fcntl
    from websockets.sync.client import connect
    from scripts.verify.probe_original_poller_ws import ROUTES
    from scripts.verify.monitor_realtime_production import _process_release
    if os.geteuid() != 0 or not re.fullmatch('[0-9a-f]{40}', commit):
        raise ValueError('root and pinned tool commit required')
    window()
    git = ('git', '-c', f'safe.directory={REPO}', '-C', str(REPO))
    if (run(*git, 'status', '--porcelain') or run(*git, 'rev-parse', 'HEAD') != commit
            or run(*git, 'rev-parse', 'origin/dev') != commit
            or Path(__file__).resolve() != REPO/'deploy/realtime/linux/replace_subscriptions_20261012.py'):
        raise RuntimeError('tool must run from clean, pushed, pinned Git checkout')
    with ExitStack() as stack:
        for name in ('/run/data-platform-realtime/native-poller-deploy.lock',
                     '/run/lock/data-platform-cold-cutover.lock', '/run/lock/data-platform-postclose.lock',
                     '/run/data-platform-realtime/qmt-recovery.lock'):
            handle = stack.enter_context(open(name, 'a'))
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if run('systemctl','show','data-platform-realtime-qmt-recovery.service','-p','ActiveState','--value') not in ('inactive', 'failed'):
            raise RuntimeError('source recovery already running')
        if json.loads((ETC/'pressure-policy.json').read_text())['mode'] != 'disabled-production':
            raise RuntimeError('production pressure policy mismatch')
        if any((ETC/n).is_symlink() or not (ETC/n).is_file() for n in FILES):
            raise RuntimeError('configuration must be regular files')
        saved = {n: (ETC/n).read_bytes() for n in FILES}
        new, sha = prepare(saved)
        old_pid, env = process_env()
        if (_process_release(int(old_pid)) != RELEASE
                or env['DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256'] != OLD_HASH):
            raise RuntimeError('source release/config differs from baseline')
        run('/usr/local/libexec/data-platform-realtime-production-legacy-guard')
        owner_check('active')
        body = metrics()
        if metric_value(body, 'active_subscription_count') != 46 or metric_value(body, 'sdk_subscription_handle_count') != 31:
            raise RuntimeError('unexpected old subscription counts')
        units = [line.split()[0] for line in run('systemctl','list-units','--type=service','--state=running',
                 '--no-legend','--plain','data-platform*').splitlines() if not line.startswith('data-platform-realtime-long-run-monitor.service ')]
        protected = tuple(u for u in units if u != SOURCE)
        if len(protected) != 36:
            raise RuntimeError('unexpected resident service inventory')
        before = snapshot(protected)
        source_before = snapshot((SOURCE,))
        configs = {u: digest(run('systemctl','cat',u).encode()) for u in units}
        protected_files = {str(p): digest(p.read_bytes()) for p in ETC.iterdir()
                           if p.is_file() and p.name not in FILES}
        links = {p: str(Path(p).resolve()) for p in ('/opt/data-platform/current',
                 '/opt/data-platform/venv-realtime-qmt','/opt/data-platform/venv-realtime-core')}
        root = Path('/var/lib/data-platform/realtime/deployment')/('subscriptions-'+time.strftime('%Y%m%dT%H%M%S'))
        root.mkdir(mode=0o700)
        for n, value in saved.items(): put(root/n, value, 0o600)
        put(root/'new-manifest.json', new[FILES[0]], 0o600)
        put(root/'manifest.json', json.dumps({'tool_commit':commit,'source_release':RELEASE,
            'before':before,'source_before':source_before,'configs':configs,'protected_files':protected_files,
            'old_sha256':OLD_HASH,'new_sha256':sha,'l1':L1,'l2':L2,'runtime_links':links}), 0o600)
        put(root/'metrics-before.prom', body, 0o600)
        put(root/'monitor-before.json', json.dumps(monitor_sample()), 0o600)
        put(root/'resources-before.json', json.dumps(resources(protected)), 0o600)
        report = {'passed':False,'tool_commit':commit,'source_release':RELEASE,'old_pid':old_pid,
                  'new_manifest_sha256':sha,'market_acceptance':'UNVERIFIED','rollback_verified':False}
        stop_hold = Event(); ready = Queue()
        def hold(route, expected):
            try:
                with connect('ws://127.0.0.1:26001'+route+'?symbols=688981.SH', proxy=None,
                             open_timeout=5, close_timeout=1, max_queue=4) as ws:
                    if json.loads(ws.recv(timeout=5)).get('type') != expected:
                        raise RuntimeError('first-frame contract')
                    ready.put(True); count=0
                    while not stop_hold.is_set():
                        try: ws.recv(timeout=1); count+=1
                        except TimeoutError: pass
                return {'route':route,'passed':True,'frames':count}
            except Exception as exc:
                ready.put(False)
                return {'route':route,'passed':False,'error':type(exc).__name__}
        with ThreadPoolExecutor(max_workers=4) as pool:
            sessions = [pool.submit(hold,*r) for r in ROUTES]
            def protect():
                if any(s.done() for s in sessions) or snapshot(protected) != before:
                    raise RuntimeError('protected process or original WS changed')
                if any(digest(run('systemctl','cat',u).encode()) != h for u,h in configs.items()):
                    raise RuntimeError('effective service config changed')
                if any(digest(Path(p).read_bytes()) != h for p,h in protected_files.items()):
                    raise RuntimeError('unrelated configuration changed')
                if any(str(Path(p).resolve()) != target for p,target in links.items()):
                    raise RuntimeError('shared release/runtime link changed')
                if run('systemctl','is-active',TIMER) != 'active':
                    raise RuntimeError('formal monitor timer stopped')
            def stop():
                source_command('stop')
                if run('systemctl','show',SOURCE,'-p','MainPID','--value') != '0':
                    raise RuntimeError('source did not stop')
                owner_check('free')
            def apply():
                protect(); window()
                for n,value in new.items(): put(ETC/n,value)
                report['configuration_applied_at_utc'] = datetime.now(timezone.utc).isoformat()
            def restore():
                for n,value in saved.items(): put(ETC/n,value)
                report['configuration_restored']=True
            def verify(rollback):
                target_hash = OLD_HASH if rollback else sha
                counts = (46,31) if rollback else (32,22)
                deadline = time.monotonic()+180
                stable = None
                while time.monotonic() < deadline:
                    protect()
                    try:
                        state = snapshot((SOURCE,))[SOURCE]
                        pid,current = process_env(); m = metrics()
                        ok = (_process_release(int(pid)) == RELEASE and pid != old_pid
                              and current.get('DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256') == target_hash
                              and metric_value(m,'role_up') == 1 and metric_value(m,'telemetry_age_seconds') < 5
                              and metric_value(m,'active_subscription_count') == counts[0]
                              and metric_value(m,'sdk_subscription_handle_count') == counts[1]
                              and state['NRestarts'] == source_before[SOURCE]['NRestarts'])
                        if ok and stable == pid:
                            owner_check('active')
                            with urllib.request.urlopen('http://127.0.0.1:26001/health',timeout=5) as r:
                                if not json.load(r).get('realtime_ready'): raise RuntimeError('entry not ready')
                            report.update(new_pid=pid,active_subscriptions=counts[0],sdk_handles=counts[1],
                                          rollback_verified=rollback,source_after=state)
                            return
                        stable = pid if ok else None
                    except (RuntimeError, FileNotFoundError, ProcessLookupError): stable=None
                    time.sleep(2)
                raise RuntimeError('source readiness deadline exceeded')
            try:
                if not all(ready.get(timeout=10) for _ in ROUTES): raise RuntimeError('original WS precheck failed')
                protect()
                print('SUBSCRIPTION_PRECHECK=PASS EVIDENCE='+str(root),flush=True)
                report['stop_started_at_utc']=datetime.now(timezone.utc).isoformat()
                transaction(stop,apply,lambda:source_command('start'),verify,restore)
                protect(); report['passed']=True
            except BaseException as exc:
                report['error_type']=type(exc).__name__
                report['error']=str(exc)
                raise
            finally:
                stop_hold.set()
                report['original_ws']=[s.result(timeout=5) for s in sessions]
                report['finished_at_utc']=datetime.now(timezone.utc).isoformat()
                put(root/'acceptance.json',json.dumps(report,indent=2),0o600)
                put(root/'metrics-after.prom',metrics(),0o600)
                put(root/'resources-after.json',json.dumps(resources(protected)),0o600)
                print(json.dumps(report),flush=True)


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tool-commit',required=True)
    deploy(parser.parse_args().tool_commit)
