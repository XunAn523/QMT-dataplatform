"""Windows scheduled consumer for one leased late-listing supplement."""
import argparse
from datetime import date
import json
import os
from pathlib import Path
import posixpath
import re
import socket
import subprocess
import sys
import time

from historical.hikyuu.ingest.daily_automation import today
from historical.hikyuu.ingest.daily_market_run_plan import load_plan
from historical.hikyuu.ingest.daily_market_supplement_lease import LEASE_LIMIT, decode as decode_lease
from historical.hikyuu.ingest.daily_market_supplement_load import load
from historical.hikyuu.ingest.inspect_terminal_market_universe import read_remote
from historical.hikyuu.ingest.run_daily_market_capture import ordered


def select(sftp, parent, names, *, now):
    if len(names) > 20000:
        raise ValueError('Supplement lease inventory exceeds limit')
    roots = {'plans': 'hikyuu_market_daily_plans',
             'calendars': 'hikyuu_market_daily_calendars',
             'supplements': 'hikyuu_market_daily_supplements'}
    def read(kind, name, limit):
        return read_remote(sftp, posixpath.join(parent, roots[kind], name), limit)
    for name in sorted(names):
        match = re.fullmatch(r'ready_([0-9a-f]{64})\.json', name)
        if not match:
            continue
        key = match.group(1)
        try:
            first = json.loads(read('supplements', name, LEASE_LIMIT))
            if not isinstance(first, dict):
                continue
            index, manifest = load(key, read)
            lease = decode_lease(json.dumps(first).encode(), key, index['plan_sha256'], now.timestamp())
            day = date.fromisoformat(manifest['trade_day'])
            if not 0 <= (now.date()-day).days <= 31 or not manifest['symbols']:
                continue
            payload = read('plans', 'plan_'+index['plan_sha256']+'.json', 4*1024*1024)
            plan = load_plan(payload, index['plan_sha256'])
            requested = lease.get('symbols',manifest['symbols'])
            if not set(requested).issubset(manifest['symbols']):
                raise ValueError('Lease requests symbols outside the manifest')
            symbols = ordered(plan, 'remaining', requested)
            second = decode_lease(read('supplements', name, LEASE_LIMIT), key,
                                  index['plan_sha256'], time.time())
            if (second['run_id'] != lease['run_id'] or second.get('symbols') != lease.get('symbols')
                    or second.get('fresh_symbols') != lease.get('fresh_symbols')):
                continue
            return index, manifest, symbols, lease
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return None


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--launcher',required=True,type=Path)
    parser.add_argument('--terminal',required=True,type=Path)
    parser.add_argument('--check-only',action='store_true')
    parser.add_argument('--integrated',action='store_true')
    args=parser.parse_args()
    if os.name!='nt' or socket.gethostname().casefold()!='xuanling07':
        raise ValueError('Run on the approved terminal host')
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp
    config=config_from_environment(os.environ)
    parent=posixpath.dirname(config.remote_root)
    if posixpath.basename(config.remote_root)!='qmt_kline':
        raise ValueError('Unexpected delivery root')
    if args.check_only:
        from historical.hikyuu.ingest.run_daily_automatic_capture import check_environment
        check_environment(args.terminal,config,connect_sftp)
        return 0
    now=today()
    if (now.hour,now.minute)<((15,30) if args.integrated else (18,0)) or (now.hour,now.minute)>=(23,30):
        print('SUPPLEMENT_OUTSIDE_WINDOW_NO_CAPTURE',flush=True)
        return 0
    ssh=sftp=None
    try:
        ssh,sftp=connect_sftp(config)
        sftp.get_channel().settimeout(30)
        directory=posixpath.join(parent,'hikyuu_market_daily_supplements')
        try:
            names=sftp.listdir(directory)
        except FileNotFoundError:
            names=[]
        selected=select(sftp,parent,names,now=now)
    finally:
        if sftp is not None: sftp.close()
        if ssh is not None: ssh.close()
    if selected is None:
        print('NO_READY_SUPPLEMENT',flush=True)
        return 0
    index,manifest,symbols,lease=selected
    fresh=set(lease.get('fresh_symbols',[]))
    exit_code=0
    for attempt,selected_symbols in ((None,[x for x in symbols if x not in fresh]),
                                     (lease['run_id'],[x for x in symbols if x in fresh])):
        if not selected_symbols: continue
        command=[sys.executable,'-u',str(args.launcher),'run_daily_market_capture',
                 '--terminal',str(args.terminal),'--plan-sha256',index['plan_sha256'],
                 '--calendar-sha256',manifest['calendar_sha256'],'--phase','remaining',
                 '--max-inflight','8','--packed-delivery','--upload-workers','2']
        if manifest['trade_day']==now.date().isoformat(): command.append('--require-same-day')
        if attempt is not None: command.extend(('--source-attempt',attempt))
        for symbol in selected_symbols: command.extend(('--symbol',symbol))
        result=subprocess.run(command)
        if result.returncode:
            exit_code=result.returncode
            break
    print(json.dumps(dict(status='SUPPLEMENT_CAPTURE_FINISHED',trade_day=manifest['trade_day'],
                          securities=len(symbols),exit_code=exit_code,
                          historical_asof_verified=False,production_writes=False)),flush=True)
    return exit_code


if __name__=='__main__':
    raise SystemExit(main())
