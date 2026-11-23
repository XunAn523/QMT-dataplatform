"""Rolling original-WS-only release update. Keep the single source unchanged."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import time
from deploy.realtime.linux.deploy_native_poller_isolation import command, atomic, wait_ready
from realtime.deployment.native_poller import layout
from scripts.verify.probe_original_poller_ws import _probe, ROUTES
from scripts.verify.probe_isolated_original_ws import check
from scripts.verify.monitor_realtime_production import _unit_snapshot


def deploy(commit):
    release=Path('/opt/data-platform/releases')/commit
    assert os.geteuid()==0 and re.fullmatch('[0-9a-f]{40}',commit)
    assert Path(__file__).resolve().is_relative_to(release)
    git=('git','-c','safe.directory=/home/xuanling/data-platform-acceptance','-C','/home/xuanling/data-platform-acceptance')
    assert command(*git,'rev-parse','HEAD')==command(*git,'rev-parse','origin/dev')==commit
    assert not command(*git,'status','--short')
    lock=open('/run/data-platform-realtime/native-poller-deploy.lock','a')
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    marker=Path('/etc/data-platform/realtime/original-ws-isolation.json')
    monitor=Path('/usr/local/libexec/data-platform-realtime-production-monitor.py')
    timer='data-platform-realtime-long-run-monitor.timer'
    monitor_unit='data-platform-realtime-long-run-monitor.service'
    value=json.loads(marker.read_text());previous=value.get('gateway_commit',value['commit'])
    assert re.fullmatch('[0-9a-f]{40}',previous) and previous!=commit
    check()
    entries=layout()
    paths=[Path('/etc/systemd/system')/e['unit'] for e in entries]
    assert all(p.is_file() and previous in p.read_text() for p in paths)
    protected={u:s['MainPID'] for u,s in _unit_snapshot().items()}
    assert all(int(pid)>0 for pid in protected.values())
    backup=Path('/var/lib/data-platform/realtime/deployment/original-contract')/(time.strftime('%Y%m%dT%H%M%SZ',time.gmtime())+'-'+commit[:12])
    backup.mkdir(parents=True,mode=0o700)
    files=[marker,monitor,*paths]
    for i,path in enumerate(files):shutil.copy2(path,backup/str(i))
    (backup/'manifest.json').write_text(json.dumps(dict(files=list(map(str,files)))))
    changed=[]
    try:
        assert command('systemctl','is-active',timer)=='active'
        command('systemctl','stop',timer)
        for _ in range(80):
            if command('systemctl','show','-P','ActiveState',monitor_unit) not in {'active','activating'}:break
            time.sleep(.5)
        else:raise RuntimeError('previous monitor still running')
        for entry,path in zip(entries,paths):
            atomic(path,path.read_text().replace(previous,commit).encode())
            command('systemd-analyze','verify',str(path))
            command('systemctl','daemon-reload')
            changed.append(entry['unit'])
            command('systemctl','restart',entry['unit'])
            wait_ready(entry['port'],commit)
            _probe('127.0.0.1',entry['port'],'688008.SH',entry['route'],dict(ROUTES)[entry['route']],strict=True)
        # The source keeps its original commit. Gateway release is independent.
        value['gateway_commit']=commit
        atomic(marker,json.dumps(value).encode())
        atomic(monitor,(release/'scripts/verify/monitor_realtime_production.py').read_bytes());monitor.chmod(0o755)
        check()
        for unit,pid in protected.items():
            assert command('systemctl','show','-P','MainPID',unit)==str(pid),'protected PID changed: '+unit
        command('systemctl','start',monitor_unit,timeout=150)
        assert command('systemctl','show','-P','Result',monitor_unit)=='success'
        command('systemctl','start',timer)
        evidence=dict(passed=True,gateway_commit=commit,source_commit=value['commit'],protected_pids_unchanged=protected,
                      rolling_units=changed,existing_connections_may_reconnect=True)
        data=json.dumps(evidence,sort_keys=True,indent=2).encode()
        (backup/'acceptance.json').write_bytes(data);digest=hashlib.sha256(data).hexdigest()
        (backup/'acceptance.json.sha256').write_text(digest+'  acceptance.json\n')
        print(json.dumps(dict(passed=True,commit=commit,evidence=str(backup/'acceptance.json'),sha256=digest)))
    except BaseException:
        for i,path in enumerate(files):shutil.copy2(backup/str(i),path)
        command('systemctl','daemon-reload')
        for unit in changed:command('systemctl','restart',unit)
        command('systemctl','start',timer)
        print('ORIGINAL_GATEWAY_ROLLBACK_COMPLETE')
        raise


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--commit',required=True)
    deploy(parser.parse_args().commit)
