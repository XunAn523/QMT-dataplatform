"""Run queued supplement receivers serially outside market-daily hours."""
import argparse
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

from historical.hikyuu.ingest.daily_market_supplement_load import load
from historical.hikyuu.ingest.run_daily_supplement_server import MANIFEST_ROOT, read_artifact


def market_idle():
    result=subprocess.run(['systemctl','show','hikyuu-market-daily-auto.service',
                           '--property=LoadState,ActiveState','--no-pager'],
                          capture_output=True,text=True,timeout=15)
    if result.returncode:
        return False
    values=dict(line.split('=',1) for line in result.stdout.splitlines() if '=' in line)
    return values.get('LoadState')=='loaded' and values.get('ActiveState') in ('inactive','failed')


def completed(key, index, manifest):
    path=MANIFEST_ROOT/('completed_'+key+'.json')
    if not path.exists():
        if path.is_symlink(): raise ValueError('Invalid completion pointer')
        return False
    if path.is_symlink() or not path.is_file() or path.stat().st_size>4096:
        raise ValueError('Invalid completion pointer')
    value=json.loads(path.read_bytes())
    if (not isinstance(value,dict) or set(value)!={'schema','index_key','receipt_sha256'}
            or value.get('schema')!='terminal-daily-supplement-completion-v1'
            or value.get('index_key')!=key or not isinstance(value.get('receipt_sha256'),str)
            or not re.fullmatch(r'[0-9a-f]{64}',value['receipt_sha256'])):
        raise ValueError('Invalid completion pointer')
    raw=read_artifact('supplements','supplement_'+value['receipt_sha256']+'.json',65536)
    if hashlib.sha256(raw).hexdigest()!=value['receipt_sha256']:
        raise ValueError('Supplement completion receipt changed')
    receipt=json.loads(raw)
    if (not isinstance(receipt,dict) or receipt.get('schema')!='terminal-daily-supplement-result-v1'
            or receipt.get('index_key')!=key or receipt.get('plan_sha256')!=index['plan_sha256']
            or receipt.get('trade_day')!=manifest['trade_day']
            or receipt.get('status') not in ('SUPPLEMENT_SQL_VERIFIED','SUPPLEMENT_VERIFIED_WITH_SUSPENSIONS')
            or receipt.get('pending')!=0 or receipt.get('review')!=0
            or type(receipt.get('verified')) is not int or type(receipt.get('suspended',0)) is not int
            or receipt['verified']<0 or receipt.get('suspended',0)<0
            or receipt['verified']+receipt.get('suspended',0)!=len(manifest['symbols'])
            or (receipt['status']=='SUPPLEMENT_SQL_VERIFIED' and receipt.get('suspended',0)!=0)
            or (receipt['status']=='SUPPLEMENT_VERIFIED_WITH_SUSPENSIONS' and receipt.get('suspended',0)<=0)
            or receipt.get('total')!=len(manifest['symbols'])):
        raise ValueError('Supplement completion receipt differs')
    return True


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--launcher',required=True,type=Path)
    parser.add_argument('--integrated',action='store_true',help='Run inside the active daily supervisor')
    args=parser.parse_args()
    if os.name!='posix' or os.geteuid()!=0:
        raise ValueError('Supplement manager requires Linux root')
    if args.integrated:
        parent=subprocess.check_output(['systemctl','show','hikyuu-market-daily-auto.service',
                                        '-p','MainPID','--value'],text=True).strip()
        if not parent.isdigit() or int(parent) != os.getppid():
            raise ValueError('Integrated recovery requires the daily supervisor as parent')
    counts=dict(verified=0,review_or_deferred=0,invalid=0)
    examples=[]
    if not MANIFEST_ROOT.exists():
        print(json.dumps(dict(status='SUPPLEMENT_MANAGER_IDLE',**counts)),flush=True)
        return 0
    if MANIFEST_ROOT.is_symlink() or not MANIFEST_ROOT.is_dir():
        raise ValueError('Invalid supplement directory')
    paths=sorted(MANIFEST_ROOT.glob('index_*.json'))
    if len(paths)>20000: raise ValueError('Supplement index inventory exceeds limit')
    for path in paths:
        match=re.fullmatch(r'index_([0-9a-f]{64})\.json',path.name)
        if not match: continue
        key=match.group(1)
        try:
            index,manifest=load(key,read_artifact)
            if completed(key,index,manifest):
                counts['verified']+=1
                continue
        except (OSError,ValueError,KeyError,TypeError):
            counts['invalid']+=1
            if len(examples)<5: examples.append(dict(index_key=key,reason='INVALID_ARTIFACT'))
            continue
        now=datetime.now(timezone(timedelta(hours=8)))
        age = (now.date() - date.fromisoformat(manifest['trade_day'])).days
        if not 0 <= age <= 31:
            print(json.dumps(dict(status='SUPPLEMENT_OUTSIDE_SOURCE_WINDOW',trade_day=manifest['trade_day'],
                                  index_key=key)),flush=True)
            counts['review_or_deferred']+=1
            if len(examples)<5: examples.append(dict(trade_day=manifest['trade_day'],reason='OUTSIDE_SOURCE_WINDOW',symbols=manifest['symbols'][:5]))
            continue
        if ((now.hour,now.minute)<((15,30) if args.integrated else (18,0))
                or (now.hour,now.minute)>=(23,30) or (not args.integrated and not market_idle())):
            counts['review_or_deferred']+=1
            if len(examples)<5: examples.append(dict(trade_day=manifest['trade_day'],reason='DAILY_WINDOW_OR_BUSY',symbols=manifest['symbols'][:5]))
            continue
        command=[sys.executable,'-u',str(args.launcher),'run_daily_supplement_server',
                 '--launcher',str(args.launcher),'--index-key',key]
        if args.integrated: command.append('--integrated')
        result=subprocess.run(command)
        try:
            verified = result.returncode == 0 and completed(key, index, manifest)
        except (OSError,ValueError,KeyError,TypeError):
            counts['invalid']+=1
            if len(examples)<5: examples.append(dict(trade_day=manifest['trade_day'],reason='INVALID_COMPLETION',symbols=manifest['symbols'][:5]))
            continue
        counts['verified' if verified else 'review_or_deferred']+=1
        if not verified and len(examples)<5:
            examples.append(dict(trade_day=manifest['trade_day'],reason='NOT_VERIFIED',symbols=manifest['symbols'][:5]))
    print(json.dumps(dict(status='SUPPLEMENT_MANAGER_FINISHED',deferred_examples=examples,**counts)),flush=True)
    return 2 if counts['review_or_deferred'] or counts['invalid'] else 0


if __name__=='__main__':
    raise SystemExit(main())
