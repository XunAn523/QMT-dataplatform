"""Install only the new maintenance timer, never restart a production owner.

Business code must already be a Git-built immutable release. The reviewed policy
draft is bound by SHA256; only --execute enables the future postclose timer.
"""
import argparse
from contextlib import ExitStack
import base64
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess

from realtime.maintenance.daily_qmt_backend import LOCKS,ROOT,POLICY,GUARD_FILES,atomic,read,run,safe_path,release_of,configuration_hashes
from realtime.maintenance.daily_qmt_memory import OWNERS,TZ,require

UNIT='data-platform-realtime-daily-memory'
SERVICE=Path('/etc/systemd/system')/(UNIT+'.service')
TIMER=Path('/etc/systemd/system')/(UNIT+'.timer')
WRAPPER=Path('/usr/local/libexec')/UNIT


def prepare_policy(snapshot,approval,*,guard_bindings=None):
    states={key:dict(value) for key,value in {**snapshot['states'],**snapshot['split_states']}.items()}
    require(len(states)==40 and set(OWNERS)<=set(states),'component_inventory')
    for value in states.values():
        value['release']=release_of(value)
        require(value['ActiveState']=='active' and int(value['MainPID'])>0 and
                re.fullmatch('[0-9a-f]{40}',value.get('release') or ''),'unhealthy_generation')
    config_hashes=configuration_hashes(json.loads(read('/etc/data-platform/realtime/split-runtime.json',65536)))
    if guard_bindings is None:guard_bindings={p:sha256(read(p)).hexdigest() for p in GUARD_FILES}
    require(set(guard_bindings)==set(GUARD_FILES),'guard_bindings_required')
    return dict(schema='daily-qmt-memory.v1',approval=approval,guard_bindings=guard_bindings,**config_hashes,
        calendar_sha256=snapshot['calendar_file_sha256'],config_sha256=snapshot['split_config_sha256'],
        subscriptions=snapshot['subscriptions'],sdk_host='127.0.0.1',sdk_port=58620,
        bindings={unit:{k:value[k] for k in ('release','unit_sha256','NRestarts')} for unit,value in states.items()},
        initial_generation={unit:{k:value[k] for k in ('MainPID','NRestarts','ExecMainStartTimestampMonotonic','unit_sha256')} for unit,value in states.items()},
        initial_boot_id=snapshot['boot_id'])


def render_files(release,policy):
    release=Path(release)
    require(release.parent==Path('/opt/data-platform/releases') and re.fullmatch('[0-9a-f]{40}',release.name),
            'fixed_release_required')
    wrapper=("#!/bin/sh\nset -eu\nexec /usr/bin/env PYTHONNOUSERSITE=1 PYTHONPATH="+str(release)+
             " /opt/data-platform/venv-realtime-core/bin/python -m realtime.maintenance.daily_qmt_backend --execute\n").encode()
    return {SERVICE:read(release/'deployment/systemd'/(UNIT+'.service')),
            TIMER:read(release/'deployment/systemd'/(UNIT+'.timer')),
            WRAPPER:wrapper,POLICY:json.dumps(policy,sort_keys=True,indent=2).encode()}


def install(release,policy,*,execute=False,verify_unchanged=None):
    files=render_files(release,policy)
    summary=dict(release=str(release),file_sha256={str(p):sha256(body).hexdigest() for p,body in files.items()},
        changed_existing_services=[],source_or_datacenter_started=False)
    if not execute:return dict(summary,mode='READ_ONLY_PLAN')
    require(os.geteuid()==0,'root_required')
    now=datetime.now(TZ)
    require(not (15*60+40<=now.hour*60+now.minute<16*60),'install_outside_recycle_window')
    ROOT.mkdir(parents=True,exist_ok=True,mode=0o700)
    require(ROOT.stat().st_uid==0 and ROOT.stat().st_mode&0o077==0,'private_journal_required')
    backup_path=ROOT/('install-backup-'+release.name+'.json')
    require(not backup_path.exists(),'candidate_install_already_attempted')
    enabled=subprocess.run(['systemctl','is-enabled',UNIT+'.timer'],capture_output=True,timeout=10).stdout.decode().strip()
    active=subprocess.run(['systemctl','is-active',UNIT+'.timer'],capture_output=True,timeout=10).stdout.decode().strip()
    backup={}
    for path in files:
        safe_path(path)
        if path.exists():
            st=path.stat();backup[str(path)]=dict(body=base64.b64encode(read(path)).decode(),mode=st.st_mode&0o777,uid=st.st_uid,gid=st.st_gid)
        else:backup[str(path)]=None
    # Refuse an unowned pre-existing timer instead of replacing another task.
    require(not TIMER.exists() or (ROOT/'installed.json').is_file(),'unowned_timer_exists')
    atomic(backup_path,dict(files=backup,at=now.isoformat(),old_enabled=enabled,old_active=active))
    try:
        for path,body in files.items():
            temp=path.with_name('.'+path.name+'.daily-memory-'+str(os.getpid()))
            fd=os.open(safe_path(temp),os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o700 if path==WRAPPER else 0o600)
            with os.fdopen(fd,'wb') as stream:stream.write(body);stream.flush();os.fsync(stream.fileno())
            os.replace(temp,path)
            os.chmod(path,0o755 if path==WRAPPER else 0o600 if path==POLICY else 0o644)
        run('systemctl','daemon-reload')
        run('systemd-analyze','verify',str(SERVICE),str(TIMER),timeout=20)
        # Enabling this timer never starts its service immediately (Persistent=false).
        run('systemctl','enable','--now',UNIT+'.timer')
        run('systemctl','is-active',UNIT+'.timer')
        if verify_unchanged is not None:verify_unchanged()
        timer_state=run('systemctl','show',UNIT+'.timer','-p','NextElapseUSecRealtime','-p','ActiveState')
        summary.update(mode='INSTALLED_TIMER_ONLY',timer_state=timer_state,at=datetime.now(TZ).isoformat())
        atomic(ROOT/'installed.json',summary)
        return summary
    except Exception:
        # Only restore the four files this installer owns. Never stop an owner.
        subprocess.run(['systemctl','disable','--now',UNIT+'.timer'],capture_output=True,timeout=10)
        for path in files:
            old=backup[str(path)]
            if old is None:
                path.unlink(missing_ok=True)
            else:
                with path.open('wb') as stream:stream.write(base64.b64decode(old['body']));stream.flush();os.fsync(stream.fileno())
                os.chmod(path,old['mode']);os.chown(path,old['uid'],old['gid'])
        run('systemctl','daemon-reload')
        if enabled in ('enabled','enabled-runtime'):run('systemctl','enable',UNIT+'.timer')
        if active=='active':run('systemctl','start',UNIT+'.timer')
        raise


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--policy-draft',required=True,type=Path)
    parser.add_argument('--policy-sha256',required=True)
    parser.add_argument('--execute',action='store_true')
    args=parser.parse_args(argv)
    body=read(args.policy_draft,128*1024)
    require(sha256(body).hexdigest()==args.policy_sha256,'reviewed_policy_hash')
    policy=json.loads(body);require(policy.get('schema')=='daily-qmt-memory.v1' and bool(policy.get('approval')),'approval_required')
    release=Path(__file__).resolve().parents[3]
    require(read(release/'.data-platform-release-commit',128).decode().strip()==release.name,'immutable_release_required')
    import fcntl
    with ExitStack() as stack:
        for path in LOCKS:
            fd=os.open(safe_path(path),os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW,0o600)
            stream=stack.enter_context(os.fdopen(fd,'r+b'));fcntl.flock(stream,fcntl.LOCK_EX|fcntl.LOCK_NB)
        from realtime.maintenance.daily_qmt_backend import LinuxBackend
        backend=LinuxBackend(policy,release);backend.guard();snapshot=backend.snapshot()
        # Installation is allowed before cleanup; no execute/cycle occurs here.
        require(snapshot['config_sha256']==policy['config_sha256'] and snapshot['subscriptions']==policy['subscriptions'],'configuration_changed')
        def verify():
            current=backend.snapshot()
            for unit,old in snapshot['states'].items():
                require(all(old.get(k)==current['states'][unit].get(k) for k in
                    ('MainPID','NRestarts','ExecMainStartTimestampMonotonic','unit_sha256','release')),
                    'process_changed_during_timer_install:'+unit)
            require(all(snapshot.get(k)==current.get(k) for k in
                ('config_sha256','qmt_env_sha256','core_env_sha256','source_manifest_sha256','split_source_manifest_sha256','boot_id','subscriptions')),
                'configuration_changed_during_timer_install')
        print(json.dumps(install(release,policy,execute=args.execute,verify_unchanged=verify)))


if __name__=='__main__':raise SystemExit(main())
