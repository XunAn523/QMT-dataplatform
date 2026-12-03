"""Bounded AS2 acceptance against an isolated real PostgreSQL container."""
import argparse
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import threading
import time
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT))
from verification.native.async_storage.as0 import environment, run
from verification.native.local_delivery.verify import save, digest


def sources():
    files = list((ROOT/'realtime/async_storage').glob('*.py')) + list((ROOT/'realtime/async_storage').glob('*.sql'))
    files += [ROOT/'pyproject.toml', Path(__file__),Path(__file__).with_name('test_metadata.py')]
    return {p.relative_to(ROOT).as_posix():digest(p) for p in files}


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    output=args.output.resolve();output.mkdir(parents=True,exist_ok=False)
    frozen=sources();save(output/'sources.json',frozen);save(output/'environment-start.json',environment())
    container='qmt-as2-'+secrets.token_hex(6)
    password=secrets.token_urlsafe(32)
    env=dict(os.environ,POSTGRES_USER='qmt',POSTGRES_PASSWORD=password,POSTGRES_DB='qmt',PYTHONUTF8='1')
    samples=[];stop=threading.Event();started=False;monitor=None
    result=dict(stage='AS2',status='FAIL',source='mock',scope='current_host_metadata_service')

    def command(*args):
        return subprocess.check_output(['docker',*args],env=env,text=True,stderr=subprocess.STDOUT,timeout=30).strip()

    def sample():
        stats=json.loads(command('stats','--no-stream','--format','{{json .}}',container))
        size=int(command('exec',container,'du','-sk','/var/lib/postgresql/data').split()[0])*1024
        samples.append(dict(utc=time.strftime('%Y-%m-%dT%H:%M:%SZ',time.gmtime()),data_bytes=size,stats=stats))
        if size>256*1024*1024:
            stop.set()

    def watch():
        while not stop.wait(1):
            try:sample()
            except (subprocess.SubprocessError,ValueError,IndexError):pass  # restart interval has no stats

    try:
        for disk in environment()['disks'].values():
            assert disk['free']>512*1024*1024,'insufficient bounded test reserve'
        ident=command('image','inspect','postgres:16-alpine','--format','{{.Id}}')
        with socket.socket() as reservation:
            reservation.bind(('127.0.0.1',0));port=str(reservation.getsockname()[1])
        cid=command('run','--pull=never','--rm','-d','--name',container,'-p',f'127.0.0.1:{port}:5432',
            '--memory','384m','--cpus','1','--log-opt','max-size=1m','--log-opt','max-file=1',
            '-e','POSTGRES_USER','-e','POSTGRES_PASSWORD','-e','POSTGRES_DB','postgres:16-alpine',
            '-c','shared_buffers=16MB','-c','max_connections=12','-c','max_wal_size=32MB',
            '-c','min_wal_size=32MB','-c','checkpoint_timeout=30s','-c','fsync=on')
        started=True
        port=command('port',container,'5432/tcp').rsplit(':',1)[1]
        for _ in range(100):
            ready=subprocess.run(['docker','exec',container,'pg_isready','-h','127.0.0.1','-U','qmt','-d','qmt'],
                                 stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=5)
            if ready.returncode==0:break
            time.sleep(0.1)
        else:raise RuntimeError('isolated PostgreSQL not ready')
        version=command('exec',container,'postgres','--version')
        save(output/'postgres.json',dict(container=container,container_id=cid,image=ident,version=version,
             memory_limit_bytes=384*1024*1024,fsync='on',synchronous_commit='on',real_database=True))
        sample();monitor=threading.Thread(target=watch,daemon=True);monitor.start()
        test_env=dict(env,QMT_AS2_DSN=f'postgresql://qmt:{password}@127.0.0.1:{port}/qmt',QMT_AS2_CONTAINER=container)
        run([sys.executable,'-m','pytest','-q','--tb=short','--maxfail=3','-o','addopts=',Path(__file__).with_name('test_metadata.py'),
             '--junitxml',output/'tests.xml'],output/'tests.txt',env=test_env,timeout=240)
        cases=list(ET.parse(output/'tests.xml').getroot().iter('testcase'))
        assert len(cases)==25 and not any(t.find(k) is not None for t in cases for k in ('failure','error','skipped'))
        sample();assert not stop.is_set(),'database growth budget exceeded'
        assert sources()==frozen,'candidate changed during acceptance'
        result.update(status='PASS',tests=len(cases),payload_proof_adapter='controlled_ledger_AS3_native_integration_pending',
            real_sdk='UNVERIFIED',independent_replication='UNVERIFIED',physical_power_loss='UNVERIFIED',runtime_cutover='NOT_RUN')
    except Exception as exc:
        result['error']=(type(exc).__name__+': '+str(exc)).replace(password,'<redacted>')
    finally:
        stop.set()
        if monitor:monitor.join(30)
        if started:
            try:
                logs=command('logs','--tail','100',container).replace(password,'<redacted>')
                (output/'postgres-log.txt').write_text(logs,encoding='utf8')
                sample()
            finally:
                command('stop','--time','2',container)
        save(output/'resources.json',dict(samples=samples,peak_data_bytes=max((s['data_bytes'] for s in samples),default=0),
            sampling='docker stats and database directory sampled; peaks between samples not proven',task_container_removed=started))
        save(output/'environment-end.json',environment());save(output/'AS2.result.json',result)
        save(output/'artifacts.json',{p.relative_to(output).as_posix():digest(p) for p in output.rglob('*') if p.is_file() and p.name!='artifacts.json'})
    print(json.dumps(result),flush=True)
    return 0 if result['status']=='PASS' else 1


if __name__=='__main__':raise SystemExit(main())
