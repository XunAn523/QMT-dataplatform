"""Collect and deliver exchange-calendar evidence for a frozen daily plan."""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import posixpath
import re
import socket
import sys
import tempfile

sys.path.insert(0,str(Path.cwd()))
import historical.hikyuu.ingest as ingest
if str(Path(__file__).resolve().parent) not in ingest.__path__:
    ingest.__path__ = [str(Path(__file__).resolve().parent), *ingest.__path__]

from historical.hikyuu.ingest.collect_terminal_sample import verify_connection
from historical.hikyuu.ingest.daily_market_calendar import capture_calendar
from historical.hikyuu.ingest.daily_market_calendar_bundle import encode
from historical.hikyuu.ingest.daily_market_run_plan import load_plan
from historical.hikyuu.ingest.inspect_terminal_market_universe import read_remote, write_remote
from historical.hikyuu.ingest.run_terminal_market_backfill import ensure_dir


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--terminal',required=True,type=Path)
    choice=parser.add_mutually_exclusive_group(required=True)
    choice.add_argument('--plan-sha256')
    choice.add_argument('--trade-day')
    args=parser.parse_args()
    if os.name!='nt' or socket.gethostname().casefold()!='xuanling07':
        raise ValueError('Run on the approved terminal host')
    if args.plan_sha256 and not re.fullmatch(r'[0-9a-f]{64}',args.plan_sha256): raise ValueError('Invalid plan digest')
    if args.trade_day and not re.fullmatch(r'\d{4}-\d{2}-\d{2}',args.trade_day): raise ValueError('Invalid trade date')
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment,connect_sftp
    config=config_from_environment(os.environ)
    if posixpath.basename(config.remote_root)!='qmt_kline': raise ValueError('Unexpected delivery root')
    parent=posixpath.dirname(config.remote_root)
    ssh=sftp=api=None
    try:
        from xtquant import xtdata
        api=xtdata
        verify_connection(api,args.terminal.resolve(strict=True))
        ssh,sftp=connect_sftp(config)
        plan_sha=args.plan_sha256
        if args.trade_day:
            reference_path=posixpath.join(parent,'hikyuu_market_daily_plans','reference_'+args.trade_day+'.json')
            reference=json.loads(read_remote(sftp,reference_path,4096))
            if (reference.get('schema')!='terminal-daily-plan-reference-v1'
                    or reference.get('trade_day')!=args.trade_day
                    or not re.fullmatch(r'[0-9a-f]{64}',str(reference.get('plan_sha256','')))):
                raise ValueError('Invalid daily plan reference')
            plan_sha=reference['plan_sha256']
        plan_path=posixpath.join(parent,'hikyuu_market_daily_plans','plan_'+plan_sha+'.json')
        plan=load_plan(read_remote(sftp,plan_path,4*1024*1024),plan_sha)
        if args.trade_day and plan['trade_day']!=args.trade_day: raise ValueError('Plan day differs')
        evidence=capture_calendar(api,plan['trade_day'],datetime.now(timezone(timedelta(hours=8))))
        payload=encode(evidence,plan_sha)
        digest=hashlib.sha256(payload).hexdigest()
        remote_dir=posixpath.join(parent,'hikyuu_market_daily_calendars')
        ensure_dir(sftp,remote_dir)
        remote=posixpath.join(remote_dir,'calendar_'+digest+'.json')
        write_remote(sftp,remote,payload)
        root=Path.cwd()/'artifacts/historical/hikyuu/terminal_daily_calendars'
        root.mkdir(parents=True,exist_ok=True)
        local=Path(tempfile.mkdtemp(prefix='capture_',dir=root))/'calendar.json'
        local.write_bytes(payload)
        print(json.dumps(dict(status='DAILY_MARKET_CALENDAR_CAPTURED_NO_DB_WRITES',trade_day=plan['trade_day'],
                              markets={m:dict(status=evidence['markets'][m]['status'],
                                              method=evidence['markets'][m]['method'],
                                              count=evidence['markets'][m].get('count'))
                                       for m in ('SH','SZ','BJ')},plan_sha256=plan_sha,
                              calendar_sha256=digest,remote=remote,local=str(local),
                              production_writes=False,cache_deleted=False),ensure_ascii=True),flush=True)
    finally:
        if sftp is not None:sftp.close()
        if ssh is not None:ssh.close()
        if api is not None:api.disconnect()


if __name__=='__main__':
    try:
        main()
    except Exception as exc:
        from historical.hikyuu.ingest.daily_run_result import transient_transport
        if transient_transport(exc):
            print('DAILY_CALENDAR_TRANSIENT_TRANSPORT', flush=True)
            raise SystemExit(75)
        raise
