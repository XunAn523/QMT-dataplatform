"""Stdlib Linux adapter for the bounded daily QMT memory lifecycle."""
from contextlib import ExitStack
from datetime import datetime
from hashlib import sha256
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import socket
import subprocess
import time
import urllib.parse
import urllib.request
from uuid import uuid4

from realtime.maintenance.daily_qmt_memory import DATACENTER,SOURCE,OWNERS,TZ,DailyRecycleBlocked,require

ROOT=Path('/var/lib/data-platform/realtime/daily-memory')
POLICY=Path('/etc/data-platform/realtime/daily-memory.json')
MIDDAY_POLICY=Path('/etc/data-platform/realtime/daily-memory-midday-once.json')
RUNTIME=Path('/var/lib/data-platform/realtime-split')
LOCKS=('/run/data-platform-realtime/native-poller-deploy.lock',
       '/run/data-platform-realtime/original-poller-isolation.lock',
       '/run/data-platform-realtime/qmt-recovery.lock',
       '/run/lock/data-platform-cold-cutover.lock','/run/lock/data-platform-postclose.lock')
GUARD_FILES=('/usr/local/libexec/data-platform-realtime-production-legacy-guard',
 '/usr/local/libexec/data-platform-realtime-legacy-guard.py','/etc/data-platform/realtime/legacy-platform.json',
 '/var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json',
 '/var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json.sha256')


def safe_path(path):
    path=Path(path)
    require(path.is_absolute() and not path.is_symlink() and not any(p.is_symlink() for p in path.parents),'symlink_or_relative_path')
    return path


def read(path,limit=512*1024):
    path=safe_path(path)
    with path.open('rb') as stream:body=stream.read(limit+1)
    require(len(body)<=limit,'read_budget')
    return body


def run(*args,timeout=10):
    result=subprocess.run(args,capture_output=True,timeout=timeout)
    require(len(result.stdout)<=2*1024*1024,'command_output_budget')
    require(result.returncode==0,'command_failed:'+Path(args[0]).name)
    return result.stdout.decode('utf8')


def release_of(state):
    matches=set(re.findall(r'/opt/data-platform/releases/([0-9a-f]{40})(?=/|:|$)',state.get('pythonpath') or ''))
    if re.fullmatch('[0-9a-f]{40}',state.get('release') or ''):
        return state['release'] if not matches or matches=={state['release']} else None
    return matches.pop() if len(matches)==1 else None


def configuration_hashes(config):
    # QMT's SDK manifest and the split parity manifest are distinct documents.
    # Bind both without comparing one document's digest against the other's.
    values={key:sha256(read('/etc/data-platform/realtime/'+name,65536)).hexdigest() for key,name in
        (('qmt_env_sha256','qmt.env'),('core_env_sha256','core.env'),('source_manifest_sha256','qmt-subscriptions.json'))}
    source=safe_path(config['source_manifest_path'])
    require(source.parent==Path('/etc/data-platform/realtime'),'split_manifest_scope')
    values['split_source_manifest_sha256']=sha256(read(source,65536)).hexdigest()
    require(values['split_source_manifest_sha256']==config['source_manifest_sha256'],'split_manifest_changed')
    return values


def datacenter_memory():
    cg_name=run('systemctl','show',DATACENTER,'-p','ControlGroup','--value').strip()
    require(not cg_name or cg_name.startswith('/data.slice/'),'datacenter_cgroup_scope')
    cg=Path('/sys/fs/cgroup'+cg_name) if cg_name else None
    def number(name):
        path=cg/name if cg is not None else None
        return int(read(path,256)) if path is not None and path.is_file() else 0
    events=dict(line.split() for line in read(cg/'memory.events',4096).decode().splitlines()) if cg is not None and (cg/'memory.events').exists() else {}
    limit=int(run('systemctl','show',DATACENTER,'-p','MemoryMax','--value').strip())
    return dict(current=number('memory.current'),max=limit,oom=int(events.get('oom',0)),oom_kill=int(events.get('oom_kill',0)))


def atomic(path,value):
    path=safe_path(path);body=json.dumps(value,sort_keys=True,allow_nan=False).encode()
    require(len(body)<=512*1024,'record_budget')
    temp=path.with_name('.'+path.name+'.'+uuid4().hex)
    fd=os.open(temp,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
    with os.fdopen(fd,'wb') as stream:stream.write(body);stream.flush();os.fsync(stream.fileno())
    os.replace(temp,path)
    fd=os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY)
    try:os.fsync(fd)
    finally:os.close(fd)


class FileJournal:
    def __init__(self,root=ROOT,*,common_root=None):
        self.root=safe_path(root)
        self.root.mkdir(mode=0o700,parents=True,exist_ok=True)
        require(self.root.stat().st_uid==os.geteuid() and self.root.stat().st_mode&0o077==0,'private_journal_required')
        self.path=None
        self.common_root=common_root
    def claim(self,day):
        from datetime import date
        require(date.fromisoformat(day).isoformat()==day,'invalid_day')
        self.path=safe_path(self.root/(day+'.jsonl'))
        try:fd=os.open(self.path,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
        except FileExistsError:raise DailyRecycleBlocked('already_attempted_today') from None
        with os.fdopen(fd,'wb') as stream:
            stream.write(json.dumps(dict(stage='CLAIMED',at=datetime.now(TZ).isoformat())).encode()+b'\n')
            stream.flush();os.fsync(stream.fileno())
        fd=os.open(self.root,os.O_RDONLY|os.O_DIRECTORY)
        try:os.fsync(fd)
        finally:os.close(fd)
    def record(self,stage,**data):
        require(self.path is not None,'journal_not_claimed')
        body=json.dumps(dict(stage=stage,at=datetime.now(TZ).isoformat(),**data),sort_keys=True,allow_nan=False).encode()+b'\n'
        require(self.path.stat().st_size+len(body)<=1024*1024,'journal_budget')
        fd=os.open(safe_path(self.path),os.O_WRONLY|os.O_APPEND|os.O_NOFOLLOW)
        with os.fdopen(fd,'ab') as stream:stream.write(body);stream.flush();os.fsync(stream.fileno())
        atomic(self.root/'last-status.json',dict(day=self.path.stem,stage=stage,journal=str(self.path),
            journal_sha256=sha256(read(self.path,1024*1024)).hexdigest(),at=datetime.now(TZ).isoformat()))
    def success(self,snapshot):
        atomic(self.root/'last-success.json',snapshot)
        if self.common_root is not None:atomic(self.common_root/'last-success.json',snapshot)
    def preflight_failure(self,day,reason,conditions=None):
        """Record a rejected attempt without claiming a source restart or PASS."""
        from datetime import date
        require(date.fromisoformat(day).isoformat()==day,'invalid_day')
        path=safe_path(self.root/(day+'-preflight.jsonl'))
        value=dict(day=day,stage='PREFLIGHT_FAILED',reason=reason,conditions=conditions,
                   at=datetime.now(TZ).isoformat())
        body=json.dumps(value,sort_keys=True,allow_nan=False).encode()+b'\n'
        require(len(body)<=65536 and (not path.exists() or path.stat().st_size+len(body)<=1024*1024),'journal_budget')
        fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_APPEND|os.O_NOFOLLOW,0o600)
        with os.fdopen(fd,'ab') as stream:stream.write(body);stream.flush();os.fsync(stream.fileno())
        atomic(self.root/'last-status.json',dict(value,journal=str(path)))


class LinuxBackend:
    def __init__(self,policy,release):
        from realtime.async_storage.legacy_boundary import RetiredStorage
        raise RetiredStorage('legacy Linux daily recycle is disabled; AS7 Linux qualification and new maintenance manifest required')

    def guard(self):
        require(set(self.policy.get('guard_bindings',{}))==set(GUARD_FILES),'guard_bindings_required')
        for path,digest in self.policy['guard_bindings'].items():
            require(sha256(read(path)).hexdigest()==digest,'guard_binding_changed')
        run('/usr/local/libexec/data-platform-realtime-production-legacy-guard',timeout=25)
        self.guard_ok=True

    def _cleanup(self):
        from realtime.async_storage.legacy_boundary import RetiredStorage
        raise RetiredStorage('legacy Linux daily recycle is disabled; AS7 Linux qualification and new maintenance manifest required')

    def cleanup_ready(self):
        return False  # No legacy cache proof can authorize an AS5 recycle.

    def snapshot(self):
        r=self.retained
        units=(*r.RESIDENTS,*(f'data-platform-realtime-split@{lane}.service' for lane in ('l1','l2','gateway')))
        if self.policy.get('deployment_mode') == 'HOT_ONLY':
            from realtime.deployment.cold_retirement import ACTIVE_UNITS
            units = tuple(sorted(ACTIVE_UNITS))
        states={unit:r.process_state(unit) for unit in units}
        for state in states.values():state['release']=release_of(state)
        if not self.initial_checked:
            require(read('/proc/sys/kernel/random/boot_id',256).decode().strip()==self.previous_boot,'host_reboot_requires_review')
            for unit,old in self.previous['states'].items():
                require(all(old.get(k)==states[unit].get(k) for k in ('MainPID','NRestarts','ExecMainStartTimestampMonotonic','unit_sha256')),
                        'unplanned_generation_changed:'+unit)
            self.initial_checked=True
            self._old_pids=[int(states[u]['MainPID']) for u in OWNERS]
        config_body=read('/etc/data-platform/realtime/split-runtime.json',65536);config=json.loads(config_body)
        config_hashes=configuration_hashes(config)
        calendar_body=read('/etc/data-platform/realtime/cn_a_2026.json',65536)
        mem=datacenter_memory()
        return dict(at=datetime.now(TZ).isoformat(),boot_id=read('/proc/sys/kernel/random/boot_id',256).decode().strip(),
            states=states,config_sha256=sha256(config_body).hexdigest(),calendar_sha256=sha256(calendar_body).hexdigest(),
            **config_hashes,
            calendar=json.loads(calendar_body),subscriptions=dict(l1=sorted(config['l1_symbols']),l2=sorted(config['l2_symbols'])),
            cleanup=self._cleanup(),memory=mem,monitor_timer=run('systemctl','is-active','data-platform-realtime-long-run-monitor.timer').strip(),
            pressure_policy=json.loads(read('/etc/data-platform/realtime/pressure-policy.json',65536))['mode'],guard_ok=self.guard_ok)

    def command(self,operation,unit):
        require(operation in ('stop','start') and unit in OWNERS,'mutation_not_allowed')
        if operation=='stop':run('systemctl','stop',unit,timeout=45)
        else:run('systemctl','start','--no-block',unit)

    def ports_quiet(self):
        if any(Path('/proc',str(pid)).exists() for pid in self._old_pids):return False
        text=run('ss','-tanH')
        return re.search(r':(?:58609|58620|58621)\b',text) is None

    def datacenter_ready(self):
        state=self.retained.process_state(DATACENTER)
        if state['ActiveState']!='active' or int(state['MainPID'])<=0:return False
        try:
            with socket.create_connection((self.sdk_host,self.sdk_port),timeout=1):return True
        except OSError:return False

    def subscriptions_ready(self):
        try:
            with urllib.request.urlopen('http://127.0.0.1:9108/metrics',timeout=2) as response:
                body=response.read(1024*1024+1)
            require(len(body)<=1024*1024,'metrics_budget')
            totals={}
            for name in ('active_subscription_count','sdk_subscription_handle_count','role_up'):
                matches=re.findall(r'^data_platform_realtime_'+name+r'\{[^\n]*role="qmt-source"[^\n]*\}\s+([0-9.eE+-]+)\s*$',body.decode(),re.M)
                values=[float(v) for v in matches]
                if len(values)!=1 or not all(math.isfinite(x) for x in values):return False
                totals[name]=sum(values)
            targets=len(self.policy['subscriptions']['l1'])+3*len(self.policy['subscriptions']['l2'])
            handles=int(bool(self.policy['subscriptions']['l1']))+3*len(self.policy['subscriptions']['l2'])
            return totals==dict(active_subscription_count=targets,sdk_subscription_handle_count=handles,role_up=1)
        except (OSError,ValueError):return False


def main(argv=None):
    from realtime.async_storage.legacy_boundary import RetiredStorage
    raise RetiredStorage('legacy daily recycle disabled; use native/PG administration and the qualified runtime')


if __name__=='__main__':
    try:raise SystemExit(main())
    except Exception as error:
        # Do not expose HTTP credential headers, DSNs or unfiltered subprocess stderr.
        print(json.dumps(dict(status='BLOCKED_OR_FAILED',reason=str(error) if isinstance(error,DailyRecycleBlocked) else type(error).__name__)))
        raise SystemExit(2)
