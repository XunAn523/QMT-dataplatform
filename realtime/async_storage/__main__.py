"""Offline administration of the native/PG storage bundle; no market owner."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import re

from .backup import backup,restore,verify_backup,resume_source
from .metadata import Conflict


def load(path):
    path=Path(path)
    if path.stat().st_size>65536:raise ValueError('administration manifest byte quota')
    value=json.loads(path.read_bytes())
    if set(value)-{'deployment_roots'}!={'schema','deployments','roots'} or value['schema']!='qmt.async-storage.admin.v1':
        raise ValueError('explicit administration manifest required')
    if (not 1<=len(value['roots'])<=32 or not 1<=len(value['deployments'])<=32
        or any(not re.fullmatch('[A-Za-z0-9_.-]{1,96}',k) for k in value['roots'])):
        raise ValueError('administration identity or item bound')
    roots={k:Path(v).absolute() for k,v in value['roots'].items()}
    for name,path in roots.items():
        if any(path==p or path in p.parents or p in path.parents for key,p in roots.items() if key!=name):
            raise Conflict('administration roots must be disjoint')
    return value['deployments'],roots,value.get('deployment_roots')


async def execute(args):
    if args.command=='repair-history':
        from .archive import Archive
        from realtime.fit_archive.history import ClickHouse
        if args.config.stat().st_size>65536:raise ValueError('bounded archive repair manifest required')
        value=json.loads(args.config.read_bytes())
        if set(value)!={'schema','storage','clickhouse'} or value['schema']!='qmt.archive-repair.v1':raise ValueError('archive repair manifest required')
        target=ClickHouse(**value['clickhouse'],username=os.environ['QMT_CH_USER'],password=os.environ['QMT_CH_PASSWORD'])
        archive=None
        try:
            archive=await Archive.open(**value['storage'],dsn=os.environ['QMT_STORAGE_DSN'],target=target)
            return await archive.repair_history()
        finally:
            if archive:await archive.close()
            target.close()
    if args.command=='verify-backup':
        manifest=await asyncio.to_thread(verify_backup,args.path,args.max_bytes)
        return dict(verified=True,files=len(manifest['files']),tables=len(manifest['tables']))
    deployments,roots,mapping=load(args.config)
    dsn=os.environ['QMT_STORAGE_DSN']
    if args.command=='backup':
        return await backup(dsn,deployments,roots,args.path,writers_stopped=args.writers_stopped,max_bytes=args.max_bytes,deployment_roots=mapping)
    manifest=await asyncio.to_thread(verify_backup,args.path,args.max_bytes)
    if set(deployments)!=set(manifest['deployments']):raise Conflict('administration deployments differ from backup')
    if args.command=='resume-source':
        return await resume_source(dsn,args.path,roots,writers_stopped=args.writers_stopped,max_bytes=args.max_bytes)
    return await restore(dsn,args.path,roots,source_dsn=os.environ.get('QMT_SOURCE_STORAGE_DSN'),activate=args.activate,max_bytes=args.max_bytes)


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest='command',required=True)
    repair=sub.add_parser('repair-history');repair.add_argument('--config',type=Path,required=True)
    for name in ('backup','restore','verify-backup','resume-source'):
        command=sub.add_parser(name)
        command.add_argument('--path',type=Path,required=True)
        command.add_argument('--max-bytes',type=int,default=512*1024*1024)
        if name!='verify-backup':command.add_argument('--config',type=Path,required=True)
        if name in ('backup','resume-source'):command.add_argument('--writers-stopped',action='store_true')
        if name=='restore':command.add_argument('--activate',action='store_true')
    args=parser.parse_args(argv)
    if args.command!='repair-history' and not 1024<=args.max_bytes<=512*1024*1024:parser.error('max-bytes must be between 1024 and 536870912')
    try:result=asyncio.run(execute(args))
    except Exception as error:
        # Credentials/SQL/paths in driver error messages must not leak to logs.
        print(json.dumps(dict(status='FAILED',error_type=type(error).__name__)))
        return 1
    print(json.dumps(result,ensure_ascii=True,default=str));return 0


if __name__=='__main__':raise SystemExit(main())
