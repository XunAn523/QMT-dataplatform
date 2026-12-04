"""Task-owned bounded PostgreSQL fixture, never a user database."""
from contextlib import contextmanager
import os
import secrets
import socket
import subprocess
import time


@contextmanager
def postgres(env):
    name='qmt-as3-'+secrets.token_hex(6);password=secrets.token_urlsafe(32)
    child_env=dict(env,POSTGRES_USER='qmt',POSTGRES_PASSWORD=password,POSTGRES_DB='qmt')
    def call(*args):
        return subprocess.check_output(['docker',*args],env=child_env,text=True,stderr=subprocess.STDOUT,timeout=30).strip()
    with socket.socket() as selected:
        selected.bind(('127.0.0.1',0));port=selected.getsockname()[1]
    started=False
    try:
        image=call('image','inspect','postgres:16-alpine','--format','{{.Id}}')
        cid=call('run','--pull=never','--rm','-d','--name',name,'-p',f'127.0.0.1:{port}:5432',
            '--memory','384m','--cpus','1','--log-opt','max-size=1m','--log-opt','max-file=1',
            '-e','POSTGRES_USER','-e','POSTGRES_PASSWORD','-e','POSTGRES_DB','postgres:16-alpine',
            '-c','shared_buffers=16MB','-c','max_connections=20','-c','max_wal_size=32MB','-c','min_wal_size=32MB',
            '-c','checkpoint_timeout=30s','-c','fsync=on')
        started=True
        startup=time.monotonic()+60
        while time.monotonic()<startup:
            try:
                p=subprocess.run(['docker','exec',name,'pg_isready','-h','127.0.0.1','-U','qmt','-d','qmt'],
                    stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=5)
                if not p.returncode:break
            except subprocess.TimeoutExpired:pass  # Docker startup is separate from runtime deadlines.
            time.sleep(.1)
        else:raise RuntimeError('isolated PostgreSQL startup deadline')
        yield dict(env,QMT_AS2_DSN=f'postgresql://qmt:{password}@127.0.0.1:{port}/qmt',QMT_AS2_CONTAINER=name),dict(
            name=name,container_id=cid,image=image,version=call('exec',name,'postgres','--version'))
    finally:
        if started:call('stop','--time','2',name)
