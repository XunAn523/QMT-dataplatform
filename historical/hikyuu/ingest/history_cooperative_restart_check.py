"""Read-only checks for a safe Windows history-runner restart."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import re
import subprocess
import sys

PLAN='579ab228f75c337b973cb603afc7c24ddae45b8b642084ae330772920d722330'
PIN='060f93d'
PROTECTED=(
    'historical/hikyuu/ingest/run_terminal_market_backfill.py',
    'historical/hikyuu/ingest/parallel_terminal_backfill.py',
    'historical/hikyuu/ingest/terminal_symbol_coordination.py',
    'historical/hikyuu/ingest/history_worker_attestation.py',
    'deploy/historical/hikyuu/windows/run_market_minute_backfill.ps1',
)
TASKS={'PENDING','COLLECTING','SEALED','DELIVERED','ACK_VERIFIED','EMPTY_UNRESOLVED',
       'REVIEW_REQUIRED','PRE_LISTING_EXCLUDED'}
CACHE={'CLEANED','NO_FILE','DEFERRED','COVERED_BY_GROUP','SNAPSHOT_SEALED','SNAPSHOT_DELIVERED','COVERAGE_CONFIRMED'}


def git(repo,*args):
    return subprocess.check_output(['git',*args],cwd=repo)


def git_preflight(repo):
    result=subprocess.run(['git','merge-base','--is-ancestor','HEAD','refs/remotes/origin/dev'],cwd=repo)
    if result.returncode: raise ValueError('Local HEAD is not a fast-forward ancestor')
    for path in PROTECTED:
        old=git(repo,'show',PIN+':'+path).replace(b'\r\n',b'\n')
        new=git(repo,'show','refs/remotes/origin/dev:'+path).replace(b'\r\n',b'\n')
        if old != new: raise ValueError('Cooperative runner source changed: '+path)
    def names(*args):
        return {x.decode('utf-8','surrogateescape').replace('\\','/').casefold()
                for x in git(repo,*args).split(b'\0') if x}
    incoming=names('diff','--name-only','-z','HEAD','refs/remotes/origin/dev')
    local=names('diff','--name-only','-z') | names('diff','--cached','--name-only','-z')
    local |= names('ls-files','--others','--exclude-standard','-z')
    collisions=sorted(a for a in local if any(a==b or a.startswith(b+'/') or b.startswith(a+'/') for b in incoming))
    if collisions: raise ValueError('Local files overlap incoming changes: '+', '.join(collisions[:5]))
    return dict(status='GIT_FAST_FORWARD_PREFLIGHT_PASSED',incoming_files=len(incoming),production_writes=False)


def state_risks(state):
    risks=[]
    if not isinstance(state,dict): return ['INVALID_STATE']
    if state.get('status') not in TASKS: risks.append('UNKNOWN_TASK_STATUS')
    cache=state.get('cache_cleanup')
    if cache is not None and not isinstance(cache,dict): risks.append('INVALID_CACHE_STATE')
    elif cache is not None and cache.get('status') not in CACHE: risks.append('INTERRUPTED_CACHE_OPERATION')
    exports=state.get('export_cleanup')
    if exports is not None and (not isinstance(exports,dict) or exports.get('status')!='VERIFIED'):
        risks.append('INTERRUPTED_EXPORT_CLEANUP')
    return risks


def locked(path):
    if os.name!='nt': raise ValueError('Windows only')
    import errno
    import msvcrt
    path=Path(path)
    if path.is_symlink() or not path.is_file(): raise ValueError('Lock path unavailable: '+str(path))
    if getattr(path.stat(follow_symlinks=False),'st_file_attributes',0) & 0x400:
        raise ValueError('Reparse-point lock refused')
    with path.open('r+b') as stream:
        stream.seek(0)
        try: msvcrt.locking(stream.fileno(),msvcrt.LK_NBLCK,1)
        except OSError as exc:
            if exc.errno in (errno.EACCES,errno.EAGAIN,errno.EDEADLK) or getattr(exc,'winerror',None) in (33,36):
                return True
            raise
        stream.seek(0)
        msvcrt.locking(stream.fileno(),msvcrt.LK_UNLCK,1)
    return False


def inspect_states(root):
    from historical.hikyuu.ingest.run_terminal_holdings_backfill import load_state
    root=Path(root)
    if not (root/'STOP').is_file(): raise ValueError('Historical STOP marker missing')
    if locked(root/'runner.lock'): raise ValueError('Historical runner still active')
    locks=root/'symbol_locks'
    if locks.is_symlink() or not locks.is_dir() or getattr(locks.stat(follow_symlinks=False),'st_file_attributes',0) & 0x400:
        raise ValueError('Unexpected lock directory')
    busy=[p.name for p in locks.glob('*.lock') if locked(p)]
    if busy: raise ValueError('Symbol locks still active: '+', '.join(busy[:10]))
    tasks=root/'tasks'
    if tasks.is_symlink() or not tasks.is_dir() or getattr(tasks.stat(follow_symlinks=False),'st_file_attributes',0) & 0x400:
        raise ValueError('Task directory unavailable')
    counts,cache_counts=Counter(),Counter()
    risks=[]
    index=0
    for index,path in enumerate(tasks.glob('*.json'),1):
        if (path.is_symlink() or not path.is_file() or path.stat().st_size>4*1024*1024
                or getattr(path.stat(follow_symlinks=False),'st_file_attributes',0) & 0x400):
            raise ValueError('Invalid task file: '+path.name)
        try: state=load_state(path)
        except Exception as exc:
            risks.append(dict(task=path.name,reasons=['STATE_READ_ERROR'],error_type=type(exc).__name__))
            continue
        counts[state.get('status','<missing>')]+=1
        cleanup=state.get('cache_cleanup')
        if isinstance(cleanup,dict): cache_counts[cleanup.get('status','<missing>')]+=1
        issues=state_risks(state)
        if issues: risks.append(dict(task=path.name,reasons=issues))
        if index%5000==0: print(json.dumps(dict(event='HISTORY_STATE_SCAN_PROGRESS',tasks=index)),flush=True)
    return dict(status='HISTORY_STOPPED_SAFE' if not risks else 'HISTORY_STOPPED_REQUIRES_REVIEW',
                tasks=index,task_counts=dict(counts),cache_counts=dict(cache_counts),
                risky_states=len(risks),risk_examples=risks[:10],production_writes=False,cache_deleted=False)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode',choices=('git','runner','states','proof'),required=True)
    args=parser.parse_args()
    repo=Path.cwd()
    sys.path.insert(0,str(repo))
    root=repo/'artifacts/historical/hikyuu/terminal_market_backfill'/PLAN
    if args.mode=='git': result=git_preflight(repo)
    elif args.mode=='runner': result=dict(status='RUNNER_ACTIVE' if locked(root/'runner.lock') else 'RUNNER_STOPPED')
    elif args.mode=='states': result=inspect_states(root)
    else:
        from historical.hikyuu.ingest.history_worker_attestation import require_active_cooperative
        require_active_cooperative(root,PLAN,repo/'historical/hikyuu/ingest')
        result=dict(status='COOPERATIVE_HISTORY_VERIFIED')
    print(json.dumps(result,ensure_ascii=True),flush=True)
    if result['status']=='HISTORY_STOPPED_REQUIRES_REVIEW': raise SystemExit(2)


if __name__=='__main__':main()
