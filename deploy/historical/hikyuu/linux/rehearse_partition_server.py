"""Run the synthetic partition rehearsal on a disposable isolated server."""
from datetime import datetime
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile
import time
from zoneinfo import ZoneInfo

from rehearse_partition_mutation import docker, sql, verify


def create_args(image, cpus):
    if not re.fullmatch(r'sha256:[0-9a-f]{64}',image): raise ValueError('Invalid image identity')
    if not cpus or any(type(cpu) is not int or cpu < 0 for cpu in cpus):
        raise ValueError('Invalid CPU list')
    return ['create','--network','none','--cpus','2','--cpuset-cpus',','.join(map(str,cpus)),
            '--memory','2g','--pids-limit','512',
            '--security-opt','no-new-privileges','--env','CLICKHOUSE_SKIP_USER_SETUP=1',image]


def server_error_log(cid):
    with tempfile.TemporaryFile() as archive:
        result=subprocess.run(['docker','cp',cid+':/var/log/clickhouse-server/clickhouse-server.err.log','-'],
                              stdout=archive,stderr=subprocess.PIPE,timeout=15)
        if result.returncode: return 'UNAVAILABLE'
        archive.seek(0)
        with tarfile.open(fileobj=archive,mode='r:*') as tar:
            members=[item for item in tar.getmembers() if item.isfile()
                     and Path(item.name).name=='clickhouse-server.err.log']
            if len(members)!=1: return 'UNAVAILABLE'
            item=members[0]
            with tar.extractfile(item) as log:
                log.seek(max(0,item.size-3000))
                return log.read(3000).decode('utf-8',errors='replace')


def main():
    if os.geteuid()!=0: raise ValueError('Run as root')
    now=datetime.now(ZoneInfo('Asia/Shanghai'))
    if (14,15)<=(now.hour,now.minute)<(18,0): raise ValueError('Daily priority window')
    for unit in ('hikyuu-market-daily-auto.service','hikyuu-daily-incremental.service'):
        state=subprocess.run(['systemctl','show',unit,'-p','ActiveState','--value'],
                             check=True,capture_output=True,text=True,timeout=10).stdout.strip()
        if state not in ('inactive','failed'): raise ValueError('Daily service busy')
    image=docker('inspect','quant-clickhouse','--format','{{.Image}}')
    cid=docker(*create_args(image,sorted(os.sched_getaffinity(0))[:2]))
    if not re.fullmatch(r'[0-9a-f]{64}',cid): raise ValueError('Invalid disposable container identity')
    try:
        try:
            with tempfile.TemporaryDirectory(prefix='hikyuu-scratch-config-') as directory:
                config=Path(directory)/'pool.xml'
                config.write_text('<clickhouse><background_schedule_pool_size replace="replace">16'
                                  '</background_schedule_pool_size></clickhouse>\n',encoding='utf-8')
                config.chmod(0o644)
                docker('cp',str(config),cid+':/etc/clickhouse-server/config.d/zz-probe-pool.xml')
            docker('start',cid)
            deadline=time.monotonic()+45
            while True:
                try:
                    version=docker('exec',cid,'clickhouse-client','--query','SELECT version()',timeout=5)
                    break
                except (RuntimeError,subprocess.TimeoutExpired):
                    if docker('inspect',cid,'--format','{{.State.Running}}')!='true':
                        raise RuntimeError('Scratch server exited before readiness')
                    if time.monotonic()>=deadline: raise RuntimeError('Scratch server did not become ready')
                    time.sleep(1)
            output=docker('exec','-i',cid,'clickhouse-client','--multiquery','--max_threads=2',
                          input=sql(),timeout=180)
            result=verify(output)
            print(json.dumps(dict(status='ISOLATED_SERVER_PARTITION_MUTATION_REHEARSED',version=version,
                                  synthetic_rows_per_table=300000,updates_per_table=5,
                                  production_writes=False,**result)),flush=True)
        except Exception:
            for label,args in (('state',('inspect',cid,'--format','{{json .State}}')),
                               ('logs',('logs','--tail','30',cid))):
                try: print('SCRATCH_'+label.upper(),docker(*args)[-3000:],flush=True)
                except Exception as exc: print('SCRATCH_'+label.upper()+'_ERROR',type(exc).__name__,flush=True)
            try: print('SCRATCH_SERVER_ERROR_LOG',server_error_log(cid),flush=True)
            except Exception as exc: print('SCRATCH_SERVER_ERROR_LOG_ERROR',type(exc).__name__,flush=True)
            raise
    finally:
        docker('rm','-f','-v',cid)


if __name__=='__main__': main()
