"""G00 post-close tool check only: four original routes, serial, no business PASS.

No deployment, SDK, cold query, forced disconnect or retry. Execute requires a
date/window/limit profile. Never starts the old morning observer's main().
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

from scripts.verify.monitor_acceptance_window import (
    BudgetStop, Observer, ORIGINAL, ROOT, Sink, finish_run, gates, snapshot,
    utc, validate_profile,
)


@contextmanager
def task_lock(path):
    """Same lock as the existing smoke/morning tools; never remove its file."""
    path.parent.mkdir(parents=True,exist_ok=True)
    with path.open('a+b') as handle:
        handle.seek(0,2)
        if not handle.tell(): handle.write(b'0'); handle.flush()
        handle.seek(0)
        if os.name=='nt':
            import msvcrt
            msvcrt.locking(handle.fileno(),msvcrt.LK_NBLCK,1)
        else:
            import fcntl
            fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        try: yield
        finally:
            handle.seek(0)
            if os.name=='nt': msvcrt.locking(handle.fileno(),msvcrt.LK_UNLCK,1)
            else: fcntl.flock(handle,fcntl.LOCK_UN)


def private_directory(path):
    path.mkdir(parents=True,exist_ok=False,mode=0o700)
    if os.name=='nt':
        # whoami returns the Windows ANSI code page, not Python's UTF-8 mode.
        sid=subprocess.check_output(['whoami','/user','/fo','csv','/nh']).decode('mbcs').strip().split(',')[-1].strip('"')
        subprocess.run(['icacls',str(path),'/inheritance:r','/grant:r',f'*{sid}:(OI)(CI)F',
                        '*S-1-5-18:(OI)(CI)F'],check=True,capture_output=True)


def run(profile, output, helper, *, snapshotter=snapshot, connector=None):
    limits=profile['limits']
    from datetime import datetime
    end=min(datetime.fromisoformat(profile['end']).timestamp(),time.time()+limits['max_wall_seconds'])
    sink=Sink(output,limit=limits['max_bytes'],reserve=limits['min_free_bytes'])
    observer=Observer(sink,end,output/'STOP',connector=connector,max_connections=1)
    metadata=dict(run_id=output.name,pid=os.getpid(),started_at=utc(),plan='postclose-g00',
                  script_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  observer_sha256=hashlib.sha256((ROOT/'scripts/verify/monitor_acceptance_window.py').read_bytes()).hexdigest(),
                  helper_sha256=hashlib.sha256(helper.read_bytes()).hexdigest(),
                  profile_sha256=hashlib.sha256(json.dumps(profile,sort_keys=True).encode()).hexdigest(),
                  scheduled_end=end,max_connections=1,max_bytes=limits['max_bytes'],
                  market_correctness='UNVERIFIED',coverage_complete=False,
                  g00_stage_status='UNVERIFIED',g01_to_g14_authorized=False,
                  production_mutations=False,cold_requests=0,retries=0)
    (output/'started.json').write_text(json.dumps(metadata,indent=2),encoding='utf-8')
    checked=[]
    try:
        if not observer.active(): raise BudgetStop('stopped_before_snapshot')
        before=snapshotter(helper)
        sink.write('production_snapshot',phase='before',snapshot=before)
        gates(before,profile['trade_date'])
        server=datetime.fromisoformat(before['server_time'])
        if server.hour<15 or server.hour==15 and server.minute<5:
            raise BudgetStop('server_not_postclose')
        for route,expected in ORIGINAL:
            if not observer.active(): break
            observer.connection(route,expected,seconds=6)
            if not observer.stop.is_set(): checked.append(route)
        # Reserve enough of the same overall deadline for the bounded helper.
        if observer.active() and observer.remaining()>50 and len(checked)==4:
            after=snapshotter(helper)
            sink.write('production_snapshot',phase='after',snapshot=after)
            gates(after,profile['trade_date'],before)
            if not observer.active(): raise BudgetStop('deadline_or_operator_stop')
            observer.reason='postclose_checks_finished'
        else:
            observer.halt('incomplete_postclose_checks')
    except Exception as exc:
        observer.halt(str(exc) if isinstance(exc,BudgetStop) else 'postclose_'+type(exc).__name__)
        try: sink.write('postclose_failure',error_type=type(exc).__name__)
        except Exception: pass
    finally:
        metadata['original_routes_checked']=checked
        final=finish_run(observer,[],metadata,output)
    return final


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute',action='store_true')
    parser.add_argument('--profile',type=Path,required=True)
    parser.add_argument('--helper',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--lock',type=Path,required=True)
    parser.add_argument('--control-root',type=Path,default=ROOT,
                        help='Existing repository owning the shared lock and evidence; supports isolated code copies')
    args=parser.parse_args(argv)
    if not args.execute:
        print(json.dumps(dict(mode='DRY_RUN_NO_NETWORK',plan='postclose-g00',max_connections=1,
                              routes=[r for r,_ in ORIGINAL],max_seconds=120,production_mutations=False)))
        return 0
    # Never reuse the failed morning run or an arbitrary output/lock location.
    control_root=args.control_root.resolve()
    if not (control_root/'.git').exists(): raise BudgetStop('control_root_not_repository')
    expected_lock=(control_root/'artifacts/acceptance-production-consumer.lock').resolve()
    if args.lock.resolve()!=expected_lock: raise BudgetStop('wrong_shared_lock')
    out=args.output.resolve()
    if out.parent!=(control_root/'artifacts').resolve() or not out.name.startswith('g00-postclose-'):
        raise BudgetStop('output_scope')
    from datetime import datetime
    from scripts.verify.monitor_acceptance_window import TZ
    profile=validate_profile(args.profile,datetime.now(TZ).date().isoformat(),'postclose-g00')
    with task_lock(args.lock):
        private_directory(out)
        result=run(profile,out,args.helper)
    print(json.dumps({k:result[k] for k in ('run_id','execution_status','stop_reason','evidence_sealed','market_correctness')}))
    return 0 if result['execution_status']=='PASS' else 2


if __name__=='__main__':
    raise SystemExit(main())
