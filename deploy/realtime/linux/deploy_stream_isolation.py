"""Git-release-only additive rollout. Never restarts source or original WS."""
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

from realtime.deployment.stream_isolation import ROUTES, layout, render_ingress, render_unit, render_slice, strip_dependency_links
from scripts.verify.probe_isolated_stream_ws import check, probe
from scripts.verify.probe_isolated_original_ws import check as check_original
from scripts.verify.monitor_realtime_production import _unit_snapshot
from deploy.realtime.linux.deploy_native_poller_isolation import command, atomic, wait_ready

NGINX = Path('/etc/nginx/conf.d/data-platform-stable-26001.conf')
MONITOR = Path('/usr/local/libexec/data-platform-realtime-production-monitor.py')
MARKER = Path('/etc/data-platform/realtime/stream-ws-isolation.json')
TIMER = 'data-platform-realtime-long-run-monitor.timer'
MONITOR_UNIT = 'data-platform-realtime-long-run-monitor.service'


def deploy(repository, commit):
    assert os.geteuid() == 0 and re.fullmatch('[0-9a-f]{40}', commit)
    release = Path('/opt/data-platform/releases') / commit
    assert Path(__file__).resolve().is_relative_to(release)
    assert (release / '.data-platform-release-commit').read_text().strip() == commit
    git = ('git', '-c', f'safe.directory={repository}', '-C', str(repository))
    assert command(*git, 'rev-parse', 'HEAD') == command(*git, 'rev-parse', 'origin/dev') == commit
    assert not command(*git, 'status', '--short')
    # Shared with original-route installer: no concurrent deployment.
    lock = open('/run/data-platform-realtime/native-poller-deploy.lock', 'a')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    assert not MARKER.exists(), 'initial installation only; explicit update rollout required'
    entries = layout()
    slices = [Path(f'/etc/systemd/system/data-platform-stream-{name}.slice') for name, _, _ in ROUTES]
    units = [Path('/etc/systemd/system') / entry['unit'] for entry in entries]
    assert all(not p.exists() for p in [*units, *slices])
    for entry in entries:
        assert not command('ss', '-Hltn', f"sport = :{entry['port']}")
    check_original()
    protected = {unit: state['MainPID'] for unit, state in _unit_snapshot().items()}
    from realtime.deployment.native_poller import layout as original_layout
    for entry in original_layout():
        protected[entry['unit']] = command('systemctl', 'show', '-P', 'MainPID', entry['unit'])
    assert all(int(pid)>0 for pid in protected.values())
    assert command('systemctl', 'is-active', TIMER) == 'active'
    original = NGINX.read_text()
    candidate = render_ingress(original)
    template = command('systemctl', 'cat', 'data-platform-realtime-ws-gateway.service')
    original_units = [Path('/etc/systemd/system') / entry['unit'] for entry in original_layout()]
    assert all(path.is_file() for path in original_units)
    for entry in original_layout():
        assert not command('systemctl','show','-P','DropInPaths',entry['unit']), 'review original WS drop-ins first'
    files = [NGINX, MONITOR, MARKER, *units, *slices, *original_units]
    backup = Path('/var/lib/data-platform/realtime/deployment/stream-isolation') / (time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())+'-'+commit[:12])
    backup.mkdir(parents=True, mode=0o700)
    existed = {str(p): p.exists() for p in files}
    for index, path in enumerate(files):
        if path.exists(): shutil.copy2(path, backup / str(index))
    (backup / 'manifest.json').write_text(json.dumps(dict(files=list(map(str,files)),existed=existed)))
    try:
        command('systemctl', 'stop', TIMER)
        for _ in range(80):
            if command('systemctl','show','-P','ActiveState',MONITOR_UNIT) not in {'active','activating'}: break
            time.sleep(.5)
        else: raise RuntimeError('previous monitor still executing')
        for path, (name, _, _) in zip(slices, ROUTES): atomic(path, render_slice(name).encode())
        for path, entry in zip(units, entries): atomic(path, render_unit(template, commit, entry).encode())
        for path in original_units: atomic(path, strip_dependency_links(path.read_text()).encode())
        command('systemd-analyze', 'verify', *map(str, units))
        command('systemctl', 'daemon-reload')
        for entry in entries:
            command('systemctl', 'start', entry['unit'])
            wait_ready(entry['port'],commit)
            probe(entry['port'],entry['route'])
        print('CANDIDATES=6_READY',flush=True)
        atomic(MARKER, json.dumps(dict(commit=commit,gateways=entries,backup=str(backup))).encode())
        atomic(MONITOR, (release/'scripts/verify/monitor_realtime_production.py').read_bytes())
        MONITOR.chmod(0o755)
        atomic(NGINX, candidate.encode())
        command('nginx','-t')
        command('systemctl','reload','nginx')
        check()
        check_original()
        for unit,pid in protected.items():
            assert command('systemctl','show','-P','MainPID',unit) == str(pid), 'protected process changed: '+unit
        command('systemctl','start',MONITOR_UNIT,timeout=150)
        assert command('systemctl','show','-P','Result',MONITOR_UNIT)=='success'
        command('systemctl','enable',*(entry['unit'] for entry in entries))
        command('systemctl','start',TIMER)
        evidence=dict(passed=True,commit=commit,gateways=entries,protected_pids_unchanged=protected,
                      source_restarted=False,original_ws_restarted=False,formal_monitor='success',
                      post_close_handshakes=True,new_trading_session_data_proven=False,
                      shared_dependencies=['single QMT source','nginx','host','network'])
        data=json.dumps(evidence,sort_keys=True,indent=2).encode()
        (backup/'acceptance.json').write_bytes(data)
        digest=hashlib.sha256(data).hexdigest()
        (backup/'acceptance.json.sha256').write_text(digest+'  acceptance.json\n')
        print(json.dumps(dict(passed=True,commit=commit,evidence=str(backup/'acceptance.json'),sha256=digest)))
    except BaseException as exc:
        failures=[]
        for entry in entries:
            for operation in ('stop','disable','reset-failed'):
                result=subprocess.run(['systemctl',operation,entry['unit']],capture_output=True)
                if result.returncode and operation=='stop': failures.append(entry['unit'])
        for index,path in enumerate(files):
            if existed[str(path)]: shutil.copy2(backup/str(index),path)
            else: path.unlink(missing_ok=True)
        command('systemctl','daemon-reload')
        command('nginx','-t');command('systemctl','reload','nginx')
        command('systemctl','start',TIMER)
        print(json.dumps(dict(passed=False,rolled_back=True,error_type=type(exc).__name__,stop_failures=failures)))
        raise


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--commit',required=True)
    parser.add_argument('--repository',default='/home/xuanling/data-platform-acceptance')
    args=parser.parse_args();deploy(Path(args.repository),args.commit)
