"""Explicit, journalled cold retirement. Never restarts a retained live service.

Run from a fixed Git release as root. Phase 'retire' preserves all data; phase
'delete' is separately explicit and deletes only the previously saved manifest.
"""
from contextlib import ExitStack
from datetime import datetime
from hashlib import sha256
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import time

from realtime.deployment.cold_retirement import (ACTIVE_UNITS, RETIRED_UNITS,
    OWNED_DATA_ROOTS, MARKER, validate_delete_target, prune_legacy_guard, retired_state,
    validate_no_nested_mounts, render_module_wrapper)
from scripts.verify.acceptance_snapshot import process_state, LOCKS
from realtime.deployment.cold_retirement import actual_release

ROOT=Path('/var/lib/data-platform/realtime/deployment/cold-retirement-20261112')
NGINX=('/etc/nginx/sites-enabled/m1-cold-download-26081.conf',
       '/etc/nginx/conf.d/data-platform-fitted-uds.conf',
       '/etc/nginx/conf.d/data-platform-stable-26001.conf')
TABLES=('m1_cold_download_ticket','m1_cold_download_audit','m1_cold_file_catalog')

def run(*args, timeout=30, check=True, env=None):
    r=subprocess.run(args,capture_output=True,text=True,timeout=timeout,env=env)
    if check and r.returncode:raise RuntimeError('command failed: '+args[0]+':'+str(r.returncode))
    return r

def canonical(path):
    p=Path(path)
    if not p.is_absolute() or p.is_symlink() or any(x.is_symlink() for x in p.parents):
        raise ValueError('noncanonical path:'+str(p))
    return p

def atomic(path,body,mode=0o600):
    p=canonical(path);p.parent.mkdir(parents=True,exist_ok=True)
    tmp=p.with_name('.'+p.name+'.'+str(os.getpid()))
    fd=os.open(tmp,os.O_CREAT|os.O_EXCL|os.O_WRONLY|os.O_NOFOLLOW,mode)
    with os.fdopen(fd,'wb') as f:f.write(body);f.flush();os.fsync(f.fileno())
    os.replace(tmp,p)

def save(name,value):
    atomic(ROOT/name,(json.dumps(value,ensure_ascii=False,indent=2,sort_keys=True)+'\n').encode())

def backup(path):
    p=Path(path);target=ROOT/'config-backup'/p.relative_to('/')
    if target.exists() or target.is_symlink():return
    if p.exists() or p.is_symlink():
        target.parent.mkdir(parents=True,exist_ok=True)
        if p.is_symlink():target.symlink_to(os.readlink(p))
        elif p.is_dir():shutil.copytree(p,target,symlinks=True)
        else:shutil.copy2(p,target)

def states():return {u:process_state(u) for u in sorted(ACTIVE_UNITS)}

def assert_same(before):
    after=states()
    if after!=before:raise RuntimeError('retained live process/config/release changed')
    return after

def dependencies():
    for unit in sorted(ACTIVE_UNITS):
        r=run('systemctl','show',unit,'-p','Requires','-p','BindsTo','-p','PartOf').stdout
        if set(re.findall(r'[A-Za-z0-9_.@-]+\.(?:service|timer)',r)) & RETIRED_UNITS:
            raise RuntimeError('live unit depends on retired service:'+unit)

def pg(query):
    env=os.environ.copy()
    mapping={'PG_HOST':'PGHOST','PG_PORT':'PGPORT','PG_DATABASE':'PGDATABASE','PG_USER':'PGUSER','PG_PASSWORD':'PGPASSWORD'}
    for line in Path('/etc/xuanling/m1-cold-download.env').read_text().splitlines():
        k,sep,v=line.partition('=')
        if sep and k in mapping:env[mapping[k]]=v.strip().strip('"').strip("'")
    return run('psql','-X','-v','ON_ERROR_STOP=1','-At','-c',query,env=env,timeout=20).stdout

def data_plan():
    paths=[Path(p) for p in OWNED_DATA_ROOTS if Path(p).exists()]
    root=Path('/cold/thinktrader')
    for day in sorted(root.glob('dt=????-??-??')):
        for period in ('l2quote','l2order','l2transaction'):
            if (day/period).exists():paths.append(day/period)
    for day in sorted((root/'_work').glob('dt=????-??-??')):
        for period in ('l2quote','l2order','l2transaction'):
            if (day/('period='+period)).exists():paths.append(day/('period='+period))
    plan=[]
    for p in sorted(paths):
        validate_delete_target(str(p));canonical(p)
        st=p.stat();total=int(run('du','-sb','--',str(p),timeout=45).stdout.split()[0])
        plan.append(dict(path=str(p),device=st.st_dev,inode=st.st_ino,bytes=total))
    return plan

def retire(release):
    if (ROOT/'retired.json').exists():raise RuntimeError('retirement already completed; do not repeat')
    dependencies();before=states()
    if not all(s['ActiveState']=='active' and int(s['MainPID'])>0 and actual_release(s) for s in before.values()):
        raise RuntimeError('live baseline incomplete')
    save('before.json',before)
    for unit in sorted(RETIRED_UNITS):
        # Save effective configuration and exact local files before masking.
        result=run('systemctl','cat',unit,check=False)
        atomic(ROOT/'unit-evidence'/unit,result.stdout.encode())
        backup('/etc/systemd/system/'+unit);backup('/etc/systemd/system/'+unit+'.d')
    for p in NGINX:backup(p)
    for p in ('/etc/data-platform/realtime/daily-memory.json',
              '/var/lib/data-platform/realtime/daily-memory/last-success.json',
              '/usr/local/libexec/data-platform-realtime-daily-memory',
              '/usr/local/libexec/data-platform-realtime-production-legacy-guard',
              '/etc/data-platform/realtime/legacy-platform.json',
              '/var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json',
              '/var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json.sha256'):
        backup(p)
    save('retired-before.json',{u:retired_state(u) for u in sorted(RETIRED_UNITS)})
    # Never stop a target or shared source/datacenter/gateway.
    run('systemctl','stop',*sorted(RETIRED_UNITS),timeout=120,check=False)
    for unit in sorted(RETIRED_UNITS):
        s=retired_state(unit)
        if s['ActiveState'] in ('active','activating','deactivating') or int(s['MainPID']):
            raise RuntimeError('retired service not stopped:'+unit)
        run('systemctl','disable',unit,check=False)
        p=Path('/etc/systemd/system')/unit
        if p.exists() or p.is_symlink():p.unlink()
        p.symlink_to('/dev/null')
    run('systemctl','daemon-reload');assert_same(before)
    for p in NGINX:Path(p).unlink(missing_ok=True)
    test=run('nginx','-t',check=False)
    if test.returncode:
        for p in NGINX:
            old=ROOT/'config-backup'/Path(p).relative_to('/')
            if old.is_symlink():Path(p).symlink_to(os.readlink(old))
            elif old.exists():shutil.copy2(old,p)
        raise RuntimeError('nginx syntax failed; old configs restored, no reload')
    run('systemctl','reload','nginx');assert_same(before)
    spec_path=Path('/etc/data-platform/realtime/legacy-platform.json')
    base_path=Path('/var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json')
    spec,base,spec_body=prune_legacy_guard(json.loads(spec_path.read_bytes()),json.loads(base_path.read_bytes()))
    atomic(spec_path,spec_body,0o644)
    base_body=(json.dumps(base,ensure_ascii=False,sort_keys=True,indent=2)+'\n').encode()
    atomic(base_path,base_body,0o600)
    atomic(str(base_path)+'.sha256',(sha256(base_body).hexdigest()+'  '+base_path.name+'\n').encode(),0o600)
    profile=dict(schema='hot-only-releases.v1',components={u:actual_release(s) for u,s in before.items()},
        unit_config_sha256={u:s['unit_sha256'] for u,s in before.items()})
    atomic('/etc/data-platform/realtime/hot-only-releases.json',(json.dumps(profile,sort_keys=True)+'\n').encode(),0o644)
    marker=dict(schema='realtime-hot-only.v1',approval='2026-11-12 user explicitly approved cold data deletion and old interface retirement',
        delete_data_approved=True,legacy_interfaces_approved=True,active_units=sorted(ACTIVE_UNITS),
        retired_units=sorted(RETIRED_UNITS),observer_release=release.name)
    atomic(MARKER,(json.dumps(marker,sort_keys=True)+'\n').encode(),0o644)
    wrapper=render_module_wrapper(release.name,'scripts.verify.guard_hot_only')
    atomic('/usr/local/libexec/data-platform-realtime-production-legacy-guard',wrapper.encode(),0o755)
    run('/usr/local/libexec/data-platform-realtime-production-legacy-guard')
    policy_path=Path('/etc/data-platform/realtime/daily-memory.json');policy=json.loads(policy_path.read_bytes())
    policy['deployment_mode']='HOT_ONLY'
    policy['bindings']={u:{'release':actual_release(s),'unit_sha256':s['unit_sha256'],'NRestarts':s['NRestarts']} for u,s in before.items()}
    policy['initial_generation']={u:{k:s[k] for k in ('MainPID','NRestarts','ExecMainStartTimestampMonotonic','unit_sha256')} for u,s in before.items()}
    policy['guard_bindings']={p:sha256(Path(p).read_bytes()).hexdigest() for p in policy['guard_bindings']}
    atomic(policy_path,(json.dumps(policy,sort_keys=True)+'\n').encode())
    last_path=Path('/var/lib/data-platform/realtime/daily-memory/last-success.json');last=json.loads(last_path.read_bytes())
    last['states']={u:dict(s,release=actual_release(s)) for u,s in before.items()}
    last['deployment_mode']='HOT_ONLY';last['cold_retirement_registration_at']=datetime.now().astimezone().isoformat()
    atomic(last_path,(json.dumps(last,sort_keys=True)+'\n').encode())
    daily=render_module_wrapper(release.name,'realtime.maintenance.daily_qmt_backend')
    atomic('/usr/local/libexec/data-platform-realtime-daily-memory',daily.encode(),0o755)
    dropin=Path('/etc/systemd/system/data-platform-realtime-long-run-monitor.service.d')/('z'*32+'-hot-only.conf')
    backup(dropin)
    body=f'[Service]\nWorkingDirectory={release}\nEnvironment=PYTHONPATH={release}\nExecStart=\nExecStart=/opt/data-platform/venv-realtime-core/bin/python {release}/scripts/verify/monitor_hot_only.py --expected-commit {release.name}\n'
    atomic(dropin,body.encode(),0o644);run('systemctl','daemon-reload')
    run('systemctl','start','data-platform-realtime-long-run-monitor.service',check=False,timeout=45)
    assert_same(before)
    save('data-delete-plan.json',data_plan())
    save('retired.json',dict(at=datetime.now().astimezone().isoformat(),release=release.name,after=states(),
        retired={u:retired_state(u) for u in sorted(RETIRED_UNITS)},data_deleted=False))

def delete_data():
    os.nice(15)
    run('ionice','-c','2','-n','7','-p',str(os.getpid()))
    completed=json.loads((ROOT/'retired.json').read_bytes());before=completed['after'];assert_same(before)
    for unit in RETIRED_UNITS:
        if retired_state(unit)['ActiveState'] in ('active','activating'):raise RuntimeError('retired writer is active')
    plan=json.loads((ROOT/'data-delete-plan.json').read_bytes())
    if (ROOT/'deleted.json').exists():raise RuntimeError('deletion already completed')
    # fd-based rmtree never follows child symlinks. Check the kernel mount
    # inventory instead of re-reading millions of cold inodes before deletion.
    # This catches same-device bind mounts that an st_dev walk misses.
    if not shutil.rmtree.avoids_symlink_attacks:
        raise RuntimeError('fd-based symlink-resistant deletion required')
    mountinfo=Path('/proc/self/mountinfo').read_text()
    for row in plan:
        p=canonical(validate_delete_target(row['path']))
        validate_no_nested_mounts(str(p),mountinfo)
        if not p.exists():
            if not (ROOT/'tables-before.json').exists():raise RuntimeError('target disappeared before deletion')
            continue
        s=p.stat()
        if (s.st_dev,s.st_ino)!=(row['device'],row['inode']):raise RuntimeError('deletion identity changed')
    for proc in Path('/proc').iterdir():
        if not proc.name.isdigit():continue
        try:
            for fd in (proc/'fd').iterdir():
                try:target=os.readlink(fd).removesuffix(' (deleted)')
                except OSError:continue
                if any(target==r['path'] or target.startswith(r['path']+'/') for r in plan):
                    raise RuntimeError('open cold data FD in PID '+proc.name)
        except (FileNotFoundError,PermissionError):continue
    table_rows=json.loads(pg("SELECT coalesce(json_agg(t),'[]') FROM (SELECT table_schema,table_name FROM information_schema.tables WHERE table_name LIKE 'm1_cold_%')t"))
    existing={(r['table_schema'],r['table_name']) for r in table_rows}
    expected={('public',x) for x in TABLES}
    if existing!=expected and (existing or not (ROOT/'tables-before.json').exists()):raise RuntimeError('cold table scope differs')
    # Schema/row counts are evidence only. User explicitly approved data deletion.
    columns=json.loads(pg("SELECT coalesce(json_agg(t),'[]') FROM (SELECT table_schema,table_name,column_name,data_type,column_default,is_nullable FROM information_schema.columns WHERE table_name LIKE 'm1_cold_%' ORDER BY table_name,ordinal_position)t"))
    counts={name:pg('SELECT count(*) FROM public.'+name).strip() for name in TABLES} if existing else {}
    fks=pg("SELECT coalesce(json_agg(t),'[]') FROM (SELECT conname,conrelid::regclass::text AS from_table,confrelid::regclass::text AS to_table FROM pg_constraint WHERE contype='f' AND (conrelid::regclass::text LIKE 'm1_cold_%' OR confrelid::regclass::text LIKE 'm1_cold_%'))t")
    if any(r['from_table'] not in TABLES or r['to_table'] not in TABLES for r in json.loads(fks)):raise RuntimeError('external table dependency')
    if not (ROOT/'tables-before.json').exists():
        save('tables-before.json',dict(tables=table_rows,columns=columns,counts=counts,foreign_keys=json.loads(fks)))
    # RESTRICT, one transaction, no CASCADE and no shared database drop.
    if existing:
        pg('BEGIN; SET LOCAL lock_timeout=\'3s\'; DROP TABLE '+', '.join('public.'+x for x in TABLES)+' RESTRICT; COMMIT;')
    for i,row in enumerate(plan):
        path=canonical(row['path'])
        if path.exists():shutil.rmtree(path)
        save('delete-progress.json',dict(completed=i+1,total=len(plan),last=row))
    assert_same(before)
    save('deleted.json',dict(at=datetime.now().astimezone().isoformat(),paths=plan,
        bytes=sum(r['bytes'] for r in plan),tables=list(TABLES),protected_after=states(),
        retained_clickhouse_tables=['data_platform_realtime.l1_bars','data_platform_realtime.l1_exceptions','data_platform_realtime.l2_exceptions']))

def main():
    parser=argparse.ArgumentParser();parser.add_argument('--phase',choices=('retire','delete'),required=True)
    parser.add_argument('--execute',action='store_true');args=parser.parse_args()
    release=Path(__file__).resolve().parents[3]
    if os.geteuid()!=0 or release.parent!=Path('/opt/data-platform/releases') or not re.fullmatch('[0-9a-f]{40}',release.name) or (release/'.data-platform-release-commit').read_text().strip()!=release.name:
        raise RuntimeError('root and immutable Git release required')
    if not args.execute:raise RuntimeError('--execute required')
    ROOT.mkdir(mode=0o700,parents=True,exist_ok=True)
    with ExitStack() as stack:
        for name in LOCKS:
            stream=stack.enter_context(open(name,'a+b'));fcntl.flock(stream,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if args.phase=='retire':retire(release)
        else:delete_data()
    print(json.dumps(dict(status='COMPLETED',phase=args.phase,evidence=str(ROOT))))

if __name__=='__main__':main()
