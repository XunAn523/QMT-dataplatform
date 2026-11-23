"""Scoped four-gateway cutover. Preserve upstream and the loopback legacy API."""
from contextlib import ExitStack
from datetime import datetime,timezone,timedelta
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time

from realtime.gateway_layout import INTRANET_HOST,PORTS,UNITS

NGINX=Path('/etc/nginx/conf.d/data-platform-stable-26001.conf')
MARKER=Path('/etc/data-platform/realtime/public-gateway-releases.json')
MONITOR=Path('/etc/systemd/system/data-platform-realtime-long-run-monitor.service.d/zzzzzzzzzz-public-gateways.conf')
LOCKS=('/run/data-platform-realtime/native-poller-deploy.lock',
       '/run/data-platform-realtime/original-poller-isolation.lock',
       '/run/data-platform-realtime/qmt-recovery.lock',
       '/run/lock/data-platform-cold-cutover.lock','/run/lock/data-platform-postclose.lock')
LIMITS={'l1_raw':10,'l2_raw':10,'l1_features':10,'l2_features':20}


def run(*args,timeout=20,check=True):
    p=subprocess.run(args,capture_output=True,text=True,timeout=timeout)
    if check and p.returncode:raise RuntimeError('command failed: '+args[0]+' '+str(p.returncode))
    return p.stdout.strip()


def listener_available(host,port):
    import socket
    with socket.socket() as probe:
        # Match the real HTTP server bind. Established connections from retired
        # nginx workers must not be mistaken for a still-listening old socket.
        probe.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        try:probe.bind((host,port))
        except OSError:return False
    return True


def render_compatibility(text,expected_sha256):
    if hashlib.sha256(text.encode()).hexdigest()!=expected_sha256:raise ValueError('nginx config drift')
    old='listen '+INTRANET_HOST+':26001;';new='listen '+INTRANET_HOST+':26080;'
    if text.count(old)!=1 or new in text or 'listen 127.0.0.1:26001;' not in text:
        raise ValueError('reviewed private/loopback listener pair required')
    output=text.replace(old,new)
    mapping={'/ws/quote':26001,'/ws/poller/l2/quote':26002,'/ws/poller/l2/order':26002,
        '/ws/poller/l2/transaction':26002,'/ws/l2-book':26022,'/ws/bars':26011,
        '/api/v1/realtime/subscriptions':26011,'/api/v1/quote/realtime':26011,
        '/api/v1/quote/realtime/batch':26011,'/api/v1/realtime/bars/history':26011}
    for path,port in mapping.items():
        pattern=r'(location\s*=\s*'+re.escape(path)+r'\s*\{)([^{}]*)(\})'
        matches=list(re.finditer(pattern,output))
        if len(matches)!=1:raise ValueError('exact compatibility route missing or duplicated: '+path)
        m=matches[0];body=m.group(2)
        if body.count('proxy_pass ')!=1:raise ValueError('one upstream required')
        body=re.sub(r'proxy_pass\s+[^;]+;',f'proxy_pass http://{INTRANET_HOST}:{port};',body)
        output=output[:m.start(2)]+body+output[m.end(2):]
    return output


def state():
    from scripts.verify.acceptance_snapshot import RESIDENTS,process_state
    return {u:process_state(u) for u in (*RESIDENTS,*(f'data-platform-realtime-split@{r}.service' for r in ('l1','l2','gateway')))}


def put(path,body,mode=0o644,gid=0):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    if path.is_symlink():raise ValueError('refuse config symlink')
    temp=path.with_name(path.name+'.four-gateway-new')
    with temp.open('xb') as f:f.write(body);f.flush();os.fsync(f.fileno())
    os.chmod(temp,mode);os.chown(temp,0,gid);os.replace(temp,path)


def verify_protected(root):
    old=json.loads((root/'protected-before.json').read_text());new=state()
    changed={u:[k for k in ('MainPID','NRestarts','ExecMainStartTimestampMonotonic','unit_sha256','pythonpath') if old[u].get(k)!=new[u].get(k)] for u in old}
    changed={u:k for u,k in changed.items() if k}
    (root/('protected-check-'+str(time.time_ns())+'.json')).write_text(json.dumps(dict(changed=changed,states=new),indent=2))
    if changed:raise RuntimeError('protected component changed: '+','.join(changed))


def backup(root,paths):
    entries=[]
    for i,path in enumerate(paths):
        path=Path(path);entry=dict(path=str(path),exists=path.exists())
        if path.is_symlink():raise ValueError('backup refuses symlink')
        if path.exists():
            s=path.stat();body=path.read_bytes();name=f'backup-{i:03d}'
            (root/name).write_bytes(body);entry.update(file=name,mode=s.st_mode&0o777,uid=s.st_uid,gid=s.st_gid,sha256=hashlib.sha256(body).hexdigest())
        entries.append(entry)
    (root/'rollback-manifest.json').write_text(json.dumps(entries,indent=2))


def restore(root):
    entries=json.loads((root/'rollback-manifest.json').read_text())
    for role,unit in reversed(list(UNITS.items())):run('systemctl','stop',unit,check=False)
    for e in entries:
        p=Path(e['path'])
        if e['exists']:
            body=(root/e['file']).read_bytes()
            if hashlib.sha256(body).hexdigest()!=e['sha256']:raise RuntimeError('rollback backup hash mismatch')
            put(p,body,e['mode'],e['gid']);os.chown(p,e['uid'],e['gid'])
        elif p.exists():p.unlink()
    run('nginx','-t');run('systemctl','reload','nginx');run('systemctl','daemon-reload')
    for unit in UNITS.values():run('systemctl','disable',unit,check=False)
    verify_protected(root)
    (root/'ROLLED_BACK.json').write_text(json.dumps(dict(at=datetime.now().astimezone().isoformat())))


def prepare(root,commit,expected_nginx):
    import pwd
    from realtime.original_public_gateway import make_config as raw_config,render_unit as raw_unit
    from realtime.function_public_gateway import make_config as feature_config,render_unit as feature_unit
    root.mkdir(parents=True,exist_ok=False);root.chmod(0o700)
    split=json.loads(Path('/etc/data-platform/realtime/split-runtime.json').read_text())
    user='dp-realtime-qmt';gid=pwd.getpwnam(user).pw_gid;files={}
    (root/'protected-before.json').write_text(json.dumps(state(),indent=2))
    configs={}
    for role in PORTS:
        cfg=Path('/etc/data-platform/realtime/public-'+role.replace('_','-')+'.json')
        c=(raw_config(split,role=role[:2],max_connections=LIMITS[role]) if role.endswith('_raw')
            else feature_config(split,role=role,max_connections=LIMITS[role]))
        configs[role]=str(cfg);files[str(cfg)]=dict(body=json.dumps(c,indent=2)+'\n',mode=0o640,gid=gid)
        body=(raw_unit(role=role[:2],commit=commit,config=str(cfg),user=user) if role.endswith('_raw')
              else feature_unit(role=role,commit=commit,config=str(cfg),user=user,
                  clickhouse_credential=c.get('clickhouse_config')))
        files['/etc/systemd/system/'+UNITS[role]]=dict(body=body,mode=0o644,gid=0)
    files[str(NGINX)]=dict(body=render_compatibility(NGINX.read_text(),expected_nginx),mode=0o644,gid=0)
    files[str(MARKER)]=dict(body=json.dumps(dict(schema='four-public-gateways.v1',host=INTRANET_HOST,ports=PORTS,
        components={u:commit for u in UNITS.values()},limits=LIMITS,compatibility_port=26080),indent=2)+'\n',mode=0o644,gid=0)
    release='/opt/data-platform/releases/'+commit
    files[str(MONITOR)]=dict(body='[Service]\nWorkingDirectory='+release+'\nEnvironment=PYTHONPATH='+release+
        '\nExecStart=\nExecStart=/usr/bin/python3 '+release+'/scripts/verify/monitor_realtime_production.py --expected-commit ${DATA_PLATFORM_REALTIME_MONITOR_EXPECTED_COMMIT}\n',mode=0o644,gid=0)
    for role in PORTS:
        if run('systemctl','is-active',UNITS[role],check=False)=='active':raise RuntimeError('new unit already active')
        if Path('/etc/systemd/system/'+UNITS[role]).exists():raise RuntimeError('new unit already registered')
    backup(root,files)
    (root/'plan.json').write_text(json.dumps(dict(commit=commit,files=files,configs=configs,limits=LIMITS,expected_nginx=expected_nginx),indent=2))
    print(json.dumps(dict(status='PREPARED',evidence=str(root),components=UNITS,connection_limits=LIMITS)))


def activate(root):
    from realtime.public_gateway_monitor import collect
    plan=json.loads((root/'plan.json').read_text());verify_protected(root)
    if hashlib.sha256(NGINX.read_bytes()).hexdigest()!=plan['expected_nginx']:raise RuntimeError('nginx changed after prepare')
    if run('systemctl','is-active','data-platform-realtime-long-run-monitor.timer')!='active':raise RuntimeError('formal timer inactive')
    for port in (26002,26011,26022,26080):
        if not listener_available(INTRANET_HOST,port):raise RuntimeError('candidate public port occupied')
    try:
        # Config/units first; nginx listener is released only after the other three roles pass.
        for path,s in plan['files'].items():
            if path not in (str(NGINX),str(MARKER),str(MONITOR)):put(path,s['body'].encode(),s['mode'],s['gid'])
        run('systemctl','daemon-reload')
        for role in ('l2_raw','l1_features','l2_features'):
            run('systemctl','start',UNITS[role]);time.sleep(2)
            if run('systemctl','is-active',UNITS[role])!='active':raise RuntimeError('new gateway start failed')
        put(NGINX,plan['files'][str(NGINX)]['body'].encode());run('nginx','-t');run('systemctl','reload','nginx')
        # Old nginx workers may own the old listener while their WS connections drain.
        # Do not force-stop shared nginx or upstream processes.
        deadline=time.monotonic()+45
        while not listener_available(INTRANET_HOST,26001):
            if time.monotonic()>=deadline:raise RuntimeError('old nginx listener did not drain within cutover budget')
            time.sleep(1)
        run('systemctl','start',UNITS['l1_raw'])
        for path in (MARKER,MONITOR):
            s=plan['files'][str(path)];put(path,s['body'].encode(),s['mode'],s['gid'])
        run('systemctl','daemon-reload')
        before={u:run('systemctl','show',u,'-p','MainPID','-p','NRestarts','-p','ExecMainStartTimestampMonotonic') for u in UNITS.values()}
        for _ in range(4):time.sleep(5)
        after={u:run('systemctl','show',u,'-p','MainPID','-p','NRestarts','-p','ExecMainStartTimestampMonotonic') for u in UNITS.values()}
        if before!=after:raise RuntimeError('candidate gateway identity changed during stability observation')
        evidence=collect(json.loads(MARKER.read_text()),phase='POSTCLOSE')
        (root/'public-after.json').write_text(json.dumps(evidence,indent=2))
        if not all(evidence['checks'].values()):raise RuntimeError('four gateway health failed')
        verify_protected(root)
        for unit in UNITS.values():run('systemctl','enable',unit)
        (root/'DEPLOYED.json').write_text(json.dumps(dict(at=datetime.now().astimezone().isoformat(),commit=plan['commit'],components=UNITS,stable_seconds=20,market_correctness='UNVERIFIED'),indent=2))
        print(json.dumps(dict(status='DEPLOYED',commit=plan['commit'],evidence=str(root))))
    except Exception:
        restore(root);raise


def main():
    import fcntl
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--action',choices=('prepare','activate','rollback'),required=True)
    p.add_argument('--evidence',type=Path,required=True);p.add_argument('--commit',required=True);p.add_argument('--nginx-sha256')
    a=p.parse_args();release=Path('/opt/data-platform/releases')/a.commit
    if (not re.fullmatch('[0-9a-f]{40}',a.commit) or Path(__file__).resolve()!=release/'deploy/realtime/linux/roll_four_public_gateways.py'
            or (release/'.data-platform-release-commit').read_text().strip()!=a.commit):raise ValueError('execute fixed immutable Git release only')
    if (a.evidence.parent!=Path('/var/lib/data-platform/realtime/deployment') or not a.evidence.name.startswith('four-gateways-')):
        raise ValueError('dedicated evidence path required')
    now=datetime.now(timezone(timedelta(hours=8)))
    if now.date().isoformat()!='2026-11-09' or now.hour<15:raise RuntimeError('outside authorized 2026-11-09 postclose cutover')
    with ExitStack() as stack:
        for path in LOCKS:
            f=stack.enter_context(open(path,'a+b'));fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if a.action=='prepare':prepare(a.evidence,a.commit,a.nginx_sha256)
        elif a.action=='activate':activate(a.evidence)
        else:restore(a.evidence)


if __name__=='__main__':main()
