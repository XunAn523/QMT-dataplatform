"""Bounded, idempotent startup for the approved HOT_ONLY single QMT owner.

This operator process does not import the SDK or change application releases.
The existing source/DC units and source's own marker checks remain authoritative.
"""
import argparse
from copy import deepcopy
from contextlib import ExitStack
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import time
import urllib.request

SOURCE='data-platform-realtime-qmt-source.service'
DC='data-platform-realtime-qmt-datacenter.service'
OWNERS=(DC,SOURCE)
BASE=Path('/etc/data-platform/realtime')


def effective_environment(documents):
    """Current source's simple KEY=value files, in systemd override order."""
    values={}
    for document in documents:
        for line in document.splitlines():
            if not line or line.lstrip().startswith('#'):continue
            name,sep,value=line.partition('=')
            if sep:values[name]=value.strip().strip('"').strip("'")
    return values


def validate_filesystem_migration(before,current,paths):
    """Operator migration only: every other retained fact must be identical."""
    from scripts.verify.verify_legacy_platform_guard import _comparable
    left=deepcopy(_comparable(before));right=deepcopy(_comparable(current))
    old={v['path']:v for v in left['protected_paths']};new={v['path']:v for v in right['protected_paths']}
    if not paths or not set(paths)<=set(old) or set(old)!=set(new):raise RuntimeError('migration_path_scope')
    for path in paths:
        a,b=old[path],new[path]
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9-]{3,127}',b.get('filesystem_uuid','')):
            raise RuntimeError('migration_uuid_missing')
        if a.get('filesystem_uuid') not in (None,b['filesystem_uuid']):raise RuntimeError('filesystem_uuid_changed')
        a.pop('device',None);b.pop('device',None)
        a.pop('filesystem_uuid',None);b.pop('filesystem_uuid',None)
    right['spec_sha256']=left['spec_sha256']
    if left!=right:raise RuntimeError('migration_changes_unrelated_evidence')


def subscription_counts(document):
    rows=document.get('subscriptions')
    lanes={'l1tick','l2quote','l2order','l2transaction'}
    if not isinstance(rows,list) or len(rows)!=4:raise ValueError('four_manifest_lanes_required')
    seen=set();total=l1=0
    for row in rows:
        lane=row.get('lane');symbols=row.get('symbols')
        if (lane not in lanes or lane in seen or not isinstance(symbols,list) or not symbols
                or len(symbols)>100 or any(not isinstance(s,str) for s in symbols)
                or len(set(symbols))!=len(symbols)):
            raise ValueError('invalid_manifest_lane')
        seen.add(lane);total+=len(symbols)
        if lane=='l1tick':l1=len(symbols)
    if seen!=lanes:raise ValueError('four_manifest_lanes_required')
    return total,total-l1+1


def render_wrapper(commit):
    if not re.fullmatch('[0-9a-f]{40}',commit):raise ValueError('full_commit_required')
    release='/opt/data-platform/releases/'+commit
    return ('#!/bin/sh\nset -eu\nif [ -f /etc/data-platform/realtime/hot-only.json ]; then\n'
        f'  exec /usr/bin/env PYTHONNOUSERSITE=1 PYTHONPATH={release} '
        '/opt/data-platform/venv-realtime-core/bin/python -P -m realtime.maintenance.hot_only_recovery --execute\n'
        'fi\nexec /bin/bash '+release+'/deploy/realtime/linux/recover_qmt_source_stack.sh\n')


def recover(backend,*,guard_wait=180):
    if not 0<=guard_wait<=180:raise ValueError('bounded_guard_wait_required')
    before=backend.snapshot();backend.validate(before)
    backend.record('BEFORE',states=before)
    active=lambda unit:before[unit]['ActiveState']=='active' and int(before[unit]['MainPID'])>0
    if active(SOURCE) and not active(DC):raise RuntimeError('invalid_owner_topology')
    deadline=backend.monotonic()+guard_wait
    while True:
        try:backend.guard();break
        except RuntimeError:
            if backend.monotonic()>=deadline:raise
            backend.record('WAITING_DEPENDENCY')
            backend.sleep(min(10,deadline-backend.monotonic()))
    if not active(SOURCE):backend.owner(False)
    started=[]
    if not active(DC):
        backend.quiescent();backend.start(DC);started.append(DC)
    backend.wait(DC)
    if not active(SOURCE):
        backend.start(SOURCE);started.append(SOURCE)
    backend.wait(SOURCE)
    backend.owner(True)
    result=backend.verify()
    after=backend.snapshot();backend.validate(after)
    if any(after[u]!=before[u] for u in before if u not in OWNERS):
        raise RuntimeError('protected_identity_changed')
    backend.guard()
    backend.register(before,after)
    result.update(started=started,protected_unchanged=len(before)-len(OWNERS),
        market_acceptance='SDK_READY_ONLY_NOT_MARKET_OR_LATENCY_PASS')
    backend.record('SUCCESS',states=after,result=result)
    return result


class LinuxBackend:
    monotonic=staticmethod(time.monotonic)
    sleep=staticmethod(time.sleep)

    def __init__(self):
        from realtime.deployment.cold_retirement import load_manifest
        from realtime.maintenance.daily_qmt_backend import atomic,read,safe_path
        if os.geteuid()!=0 or load_manifest() is None:raise RuntimeError('authorized_hot_only_root_required')
        self.atomic,self.read,self.safe_path=atomic,read,safe_path
        self.profile=json.loads(read(BASE/'hot-only-releases.json',65536))
        files=self.run('systemctl','show',SOURCE,'-p','EnvironmentFiles','--value').stdout
        paths=re.findall(r'(/etc/data-platform/realtime/[A-Za-z0-9_.-]+\.env)\s+\(ignore_errors=(?:yes|no)\)',files)
        if not 1<=len(paths)<=8:raise RuntimeError('source_environment_file_inventory')
        self.qmt=effective_environment([read(safe_path(path),65536).decode() for path in paths])
        self.source_release=self.profile['components'][SOURCE]
        self.started=[]
        if not re.fullmatch('[0-9a-f]{40}',self.source_release):raise RuntimeError('approved_source_release_required')
        self.manifest=safe_path(self.qmt['DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_PATH'])
        if self.manifest.parent!=BASE:raise RuntimeError('manifest_scope')
        body=read(self.manifest,65536)
        if hashlib.sha256(body).hexdigest()!=self.qmt['DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256']:
            raise RuntimeError('manifest_hash_changed')
        self.expected_counts=subscription_counts(json.loads(body))
        self.sdk_host=self.qmt['DATA_PLATFORM_QMT_SDK_HOST'];self.sdk_port=int(self.qmt['DATA_PLATFORM_QMT_SDK_PORT'])
        if self.sdk_host not in ('127.0.0.1','::1') or self.sdk_port!=58620:raise RuntimeError('approved_sdk_endpoint_required')
        self.root=Path('/var/lib/data-platform/realtime/deployment')/('hot-only-startup-'+datetime.now().strftime('%Y%m%dT%H%M%S')+'-'+str(os.getpid()))
        self.root.mkdir(mode=0o700)
        self.record('IDENTITY',boot_id=self.boot(),source_release=self.source_release,
            manifest_sha256=hashlib.sha256(body).hexdigest(),expected_subscriptions=self.expected_counts[0],
            expected_sdk_handles=self.expected_counts[1])

    @staticmethod
    def boot():return Path('/proc/sys/kernel/random/boot_id').read_text().strip()

    def record(self,event,**fields):
        self.atomic(self.root/(event.lower()+'.json'),dict(event=event,at=datetime.now().astimezone().isoformat(),**fields))

    def run(self,*args,timeout=30,check=True,env=None):
        result=subprocess.run(args,capture_output=True,text=True,timeout=timeout,env=env)
        if check and result.returncode:raise RuntimeError('command_failed:'+Path(args[0]).name+':'+str(result.returncode))
        return result

    def snapshot(self):
        from realtime.deployment.cold_retirement import ACTIVE_UNITS
        from scripts.verify.acceptance_snapshot import process_state
        return {unit:process_state(unit) for unit in sorted(ACTIVE_UNITS)}

    def validate(self,states):
        from realtime.deployment.cold_retirement import ACTIVE_UNITS,actual_release
        if set(states)!=ACTIVE_UNITS or set(self.profile['components'])!=ACTIVE_UNITS:
            raise RuntimeError('exact_component_inventory_required')
        for unit,state in states.items():
            if state['unit_sha256']!=self.profile['unit_config_sha256'][unit]:
                raise RuntimeError('configuration_changed:'+unit)
            if state['ActiveState']=='active' and int(state['MainPID'])>0:
                if actual_release(state)!=self.profile['components'][unit]:raise RuntimeError('approved_release_changed:'+unit)
            elif unit not in OWNERS or state['ActiveState'] not in ('inactive','failed') or int(state['MainPID'])!=0:
                raise RuntimeError('unexpected_inactive_or_starting_unit:'+unit)

    def guard(self):
        self.run('/usr/local/libexec/data-platform-realtime-production-legacy-guard',timeout=30)

    def owner(self,active):
        env=dict(os.environ,PYTHONPATH='/opt/data-platform/releases/'+self.source_release,
            PYTHONNOUSERSITE='1',PYTHONDONTWRITEBYTECODE='1')
        self.run('/opt/data-platform/venv-realtime-qmt/bin/python','-P','-m','scripts.verify.verify_qmt_owner_guard',
            '--dsn-file','/etc/data-platform/realtime/credentials/control-plane-dsn',
            '--source-profile-ref',self.qmt['DATA_PLATFORM_QMT_PROFILE_ID'],
            '--expect-active' if active else '--expect-free',timeout=15,env=env)

    def quiescent(self):
        # No unknown listener or lingering old SDK connection may be displaced.
        deadline=time.monotonic()+180;quiet=0
        while time.monotonic()<deadline:
            body=self.run('ss','-tanH').stdout
            if not re.search(r':(?:58609|58620|58621)\b',body):quiet+=1
            else:quiet=0
            if quiet>=50:return
            time.sleep(.1)
        raise RuntimeError('sdk_ports_not_quiescent')

    def start(self,unit):
        if unit not in OWNERS:raise RuntimeError('owner_start_scope')
        # The pre-action snapshot retains failed counters. Only the requested
        # owner can be reset, never the protected gateways or all failed units.
        self.run('systemctl','reset-failed',unit)
        self.started.append(unit)
        self.run('systemctl','start','--no-block',unit)
        self.record('START_'+('SOURCE' if unit==SOURCE else 'DATACENTER'),unit=unit)

    def wait(self,unit):
        from scripts.verify.acceptance_snapshot import process_state
        from realtime.deployment.cold_retirement import actual_release
        deadline=time.monotonic()+150
        while time.monotonic()<deadline:
            value=process_state(unit)
            if value['ActiveState']=='failed':raise RuntimeError('owner_start_failed:'+unit)
            if unit in self.started and int(value['NRestarts'])>0:raise RuntimeError('owner_restarted_during_startup:'+unit)
            if value['ActiveState']=='active' and int(value['MainPID'])>0:
                found=actual_release(value)
                if found is None:
                    # Type=simple can publish its PID before exec/environment
                    # is visible. Keep the fixed deadline; never accept unknown.
                    time.sleep(.2);continue
                if found!=self.profile['components'][unit]:raise RuntimeError('owner_release_mismatch:'+unit)
                if unit==SOURCE:return
                try:
                    with socket.create_connection((self.sdk_host,self.sdk_port),timeout=.5):return
                except OSError:pass
            time.sleep(.2)
        raise RuntimeError('owner_ready_timeout:'+unit)

    def abort_pending(self):
        from scripts.verify.acceptance_snapshot import process_state
        for unit in reversed(self.started):
            state=process_state(unit)
            # A failed readiness/metrics check must not recycle a healthy SDK.
            # Stop only a new start still pending or already auto-restarting.
            if state['ActiveState']=='activating' or int(state['NRestarts'])>0:
                self.run('systemctl','stop',unit,timeout=95,check=False)

    def verify(self):
        from scripts.verify.verify_linux_l2_live_readiness import parse_metrics
        deadline=time.monotonic()+15
        while True:
            opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
            with opener.open('http://127.0.0.1:9108/metrics',timeout=2) as response:
                body=response.read(1024*1024+1)
            if len(body)>1024*1024:raise RuntimeError('metrics_budget')
            values=parse_metrics(body.decode())
            def series(name):return [v for (key,role,_),v in values.items() if key=='data_platform_realtime_'+name and role=='qmt-source']
            counts=series('active_subscription_count'),series('sdk_subscription_handle_count')
            if (all(len(v)==1 for v in counts) and tuple(int(v[0]) for v in counts)==self.expected_counts
                    and series('role_up')==[1.0]):break
            if time.monotonic()>=deadline:raise RuntimeError('sdk_subscription_evidence_missing')
            time.sleep(.5)
        for name in ('callback_overflow_total','would_block_total'):
            if series(name)!=[0.0]:raise RuntimeError('source_loss_or_missing_metric:'+name)
        return dict(subscriptions=self.expected_counts[0],sdk_handles=self.expected_counts[1],
            source_release=self.source_release,boot_id=self.boot(),evidence=str(self.root))

    def register(self,before,after):
        from realtime.deployment.cold_retirement import actual_release
        policy_path=BASE/'daily-memory.json'
        last_path=Path('/var/lib/data-platform/realtime/daily-memory/last-success.json')
        policy=json.loads(self.read(policy_path));last=json.loads(self.read(last_path))
        self.atomic(self.root/'daily-policy-before.json',policy);self.atomic(self.root/'daily-last-before.json',last)
        new_boot=self.boot();old_boot=last.get('boot_id',policy['initial_boot_id'])
        if old_boot==new_boot:
            for u in before:
                if u not in OWNERS and any(last['states'][u].get(k)!=before[u].get(k) for k in
                    ('MainPID','NRestarts','ExecMainStartTimestampMonotonic','unit_sha256')):
                    raise RuntimeError('unplanned_same_boot_identity:'+u)
        # All releases/configurations were validated against the approved map.
        # A new boot is acknowledged explicitly, retaining the old evidence.
        for u,state in after.items():
            policy['bindings'][u]=dict(release=actual_release(state),unit_sha256=state['unit_sha256'],NRestarts=state['NRestarts'])
            policy['initial_generation'][u]={k:state[k] for k in ('MainPID','NRestarts','ExecMainStartTimestampMonotonic','unit_sha256')}
            last['states'][u]=dict(state,release=actual_release(state))
        policy['initial_boot_id']=new_boot;last['boot_id']=new_boot
        last['last_component_registration']=dict(at=datetime.now().astimezone().isoformat(),
            reason='AUTHORIZED_HOT_ONLY_STARTUP_RECOVERY',old_boot_id=old_boot,new_boot_id=new_boot,
            units=list(OWNERS),evidence=str(self.root))
        old_policy=json.loads(self.read(policy_path));old_last=json.loads(self.read(last_path))
        try:self.atomic(policy_path,policy);self.atomic(last_path,last)
        except BaseException:
            self.atomic(policy_path,old_policy);self.atomic(last_path,old_last)
            raise


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--execute',action='store_true')
    args=parser.parse_args(argv)
    if not args.execute:print(json.dumps(dict(mode='DRY_RUN_NO_SDK',scope=list(OWNERS))));return 0
    import fcntl
    from realtime.maintenance.daily_qmt_backend import LOCKS
    with ExitStack() as stack:
        for path in sorted(set(LOCKS)):
            handle=stack.enter_context(open(path,'a+b'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        backend=LinuxBackend()
        try:result=recover(backend)
        except Exception as error:
            backend.record('FAILED',error_type=type(error).__name__,reason=str(error)[:256])
            backend.abort_pending();raise
        print(json.dumps(result))
    return 0


if __name__=='__main__':raise SystemExit(main())
