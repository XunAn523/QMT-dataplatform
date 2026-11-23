"""Receive one hash-bound supplement; drain safely before releasing the lock."""
import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
import uuid

from historical.hikyuu.ingest.daily_ack_snapshot import SnapshotReader
from historical.hikyuu.ingest.daily_market_supplement_coordinator import run
from historical.hikyuu.ingest.daily_market_supplement_load import load
from historical.hikyuu.ingest.daily_market_supplement_lease import LEASE_LIMIT
from historical.hikyuu.ingest.daily_market_supplement_store import bind_completion, persist
from historical.hikyuu.ingest.run_daily_automatic_server import LocalFiles
from historical.hikyuu.ingest.run_daily_market_delivery import PLAN_ROOT, CALENDAR_ROOT, RUN_ROOT


STOP = False
ZONE = timezone(timedelta(hours=8))
MANIFEST_ROOT = PLAN_ROOT.parent / 'hikyuu_market_daily_supplements'


def read_artifact(kind, name, limit):
    roots = {'plans': PLAN_ROOT, 'calendars': CALENDAR_ROOT, 'supplements': MANIFEST_ROOT}
    if kind not in roots or not re.fullmatch(r'(?:plan|calendar|supplement|index)_[0-9a-f]{64}\.json', name):
        raise ValueError('Invalid supplement artifact name')
    path = roots[kind] / name
    if path.is_symlink() or not path.is_file() or path.stat().st_size > limit:
        raise ValueError('Supplement artifact unavailable')
    return path.read_bytes()


def write_lease(key, value):
    target = MANIFEST_ROOT / ('ready_' + key + '.json')
    if target.is_symlink():
        raise ValueError('Invalid supplement lease')
    temp = MANIFEST_ROOT / ('.lease-' + uuid.uuid4().hex)
    try:
        with temp.open('x', encoding='utf-8') as stream:
            json.dump(value, stream, sort_keys=True, separators=(',', ':'))
            stream.flush()
            os.fsync(stream.fileno())
        temp.chmod(0o644)
        os.replace(temp, target)
        if os.name == 'posix':
            fd=os.open(MANIFEST_ROOT, os.O_RDONLY)
            try: os.fsync(fd)
            finally: os.close(fd)
    finally:
        temp.unlink(missing_ok=True)


def clear_lease(key, run_id):
    target = MANIFEST_ROOT / ('ready_' + key + '.json')
    if target.is_symlink():
        raise ValueError('Invalid supplement lease')
    if not target.exists():
        return
    if not target.is_file() or target.stat().st_size > LEASE_LIMIT:
        raise ValueError('Invalid supplement lease')
    value = json.loads(target.read_bytes())
    if not isinstance(value, dict):
        raise ValueError('Invalid supplement lease')
    if value.get('run_id') != run_id:
        raise ValueError('Supplement lease ownership changed')
    target.unlink()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--index-key',required=True)
    parser.add_argument('--launcher',required=True,type=Path)
    parser.add_argument('--max-minutes',type=int,default=25)
    parser.add_argument('--integrated',action='store_true')
    args=parser.parse_args()
    if os.name!='posix' or os.geteuid()!=0 or not 1<=args.max_minutes<=30:
        raise ValueError('Supplement receiver requires Linux root and bounded runtime')
    now=datetime.now(ZONE)
    if (now.hour,now.minute)<((15,30) if args.integrated else (18,0)) or (now.hour,now.minute)>=(23,30):
        print(json.dumps(dict(status='SUPPLEMENT_DEFERRED_FOR_DAILY',production_writes=False)))
        return 0
    _, manifest=load(args.index_key,read_artifact)
    result_dir=RUN_ROOT/('run_'+manifest['plan_sha256'])/'hikyuu_terminal_daily_results'
    reader=SnapshotReader(LocalFiles(),str(result_dir),manifest['plan_sha256'],manifest['trade_day'])
    def snapshot():
        try: reader.refresh(force=True)
        except FileNotFoundError: pass
        return reader.entries
    def start(value):
        return subprocess.Popen([sys.executable,'-u',str(args.launcher),'run_daily_market_worker',
                                 '--plan-sha256',value['plan_sha256'],'--calendar-sha256',value['calendar_sha256'],
                                 '--mode','execute','--phase','remaining','--workers','2'])
    def finish(index_key, value, summary):
        status = ('SUPPLEMENT_COMPLETED_WITH_REVIEW' if summary['review'] else
                  'SUPPLEMENT_VERIFIED_WITH_SUSPENSIONS' if summary.get('suspended') else 'SUPPLEMENT_SQL_VERIFIED')
        receipt=dict(schema='terminal-daily-supplement-result-v1',index_key=index_key,
                     plan_sha256=value['plan_sha256'],trade_day=value['trade_day'],
                     status=status,
                     historical_asof_verified=False,cache_deleted=False,**summary)
        payload=json.dumps(receipt,sort_keys=True,separators=(',',':')).encode()
        path,digest=persist(MANIFEST_ROOT,'supplement_',payload)
        if receipt['status'] in ('SUPPLEMENT_SQL_VERIFIED','SUPPLEMENT_VERIFIED_WITH_SUSPENSIONS'):
            bind_completion(MANIFEST_ROOT,index_key,digest)
        return dict(receipt,receipt_path=str(path),receipt_sha256=digest)
    def stop(*_):
        global STOP
        STOP=True
    signal.signal(signal.SIGTERM,stop)
    signal.signal(signal.SIGINT,stop)
    end=now.replace(hour=23,minute=30,second=0,microsecond=0).timestamp()
    deadline=min(time.time()+args.max_minutes*60,end)
    result=run(args.index_key,manifest,snapshot=snapshot,start_worker=start,write_lease=write_lease,
               clear_lease=clear_lease,finish=finish,stopped=lambda:STOP,deadline=deadline)
    print(json.dumps(result,ensure_ascii=True),flush=True)
    return 0 if result['status'] in ('SUPPLEMENT_SQL_VERIFIED','SUPPLEMENT_VERIFIED_WITH_SUSPENSIONS') else 2


if __name__=='__main__':
    raise SystemExit(main())
