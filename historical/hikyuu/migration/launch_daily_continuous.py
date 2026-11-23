"""Launch or inspect the remaining daily import without persisting credentials."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from import_first_daily_batch import durable_json
from probe_qmt_920680 import ROOT, READER
from test_qmt_isolated import BASE


def start_ticks(pid):
    # /proc stat comm can contain spaces: fields after the closing parenthesis
    # start at field 3; process starttime is field 22.
    return Path('/proc/'+str(pid)+'/stat').read_text().rsplit(')',1)[1].split()[19]


def alive(job):
    try: return start_ticks(job['pid'])==job['start_ticks']
    except (OSError,KeyError,IndexError): return False


def main():
    import fcntl
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--status',action='store_true')
    parser.add_argument('--start',default='2024-03-22',help='First date to process, including a previously blocked day')
    args=parser.parse_args()
    latest=BASE/'latest_daily_continuous.json'
    if args.status:
        if not latest.exists(): print('No continuous job recorded.'); return
        job=json.loads(latest.read_text())
        job['process_alive']=alive(job)
        progress=Path(job['job_directory'])/'progress.json'
        if progress.exists(): job['progress']=json.loads(progress.read_text())
        if not job['process_alive'] and job.get('progress',{}).get('status') not in ('RANGE_FINISHED','RANGE_STOPPED'):
            job['attention']='Process exited before final report; inspect job.log. Do not remove insert markers.'
        print(json.dumps(job,ensure_ascii=False,indent=2))
        return
    from import_daily_range import dates
    dates(args.start,'2026-10-09',continuous=True)
    with (BASE/'daily-launch.lock').open('a') as launch_lock:
        fcntl.flock(launch_lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if latest.exists() and alive(json.loads(latest.read_text())):
            raise RuntimeError('A continuous job is still running; use --status')
        if subprocess.check_output(['git','branch','--show-current'],cwd=ROOT,text=True).strip()!='dev':
            raise RuntimeError('Expected dev; no branch switch performed')
        commit=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip()
        auth=subprocess.check_output(['sudo','-n','python3','-c',READER],text=True)
        json.loads(auth)
        out=Path(tempfile.mkdtemp(prefix='daily_continuous_',dir=BASE))
        code=out/'code'
        code.mkdir()
        for source in Path(__file__).resolve().parent.glob('*.py'):
            shutil.copyfile(source,code/source.name)
        durable_json(out/'progress.json',dict(status='STARTING',start=args.start,end='2026-10-09'))
        with (out/'job.log').open('ab',buffering=0) as log:
            process=subprocess.Popen([sys.executable,'-u',str(code/'import_daily_range.py'),
                '--start',args.start,'--end','2026-10-09','--continuous','--auth-stdin','--job-dir',str(out)],
                stdin=subprocess.PIPE,stdout=log,stderr=subprocess.STDOUT,cwd=ROOT,start_new_session=True)
        try:
            job=dict(pid=process.pid,start_ticks=start_ticks(process.pid),commit=commit,
                     job_directory=str(out),log=str(out/'job.log'),start=args.start,end='2026-10-09')
            durable_json(latest,job)
            # The child receives credentials once through a pipe; it and its
            # native reader run as the current licensed user, not as root.
            process.stdin.write((auth.strip()+'\n').encode())
            process.stdin.close()
        except BaseException:
            process.terminate()
            process.wait(timeout=15)
            raise
        print(json.dumps(job,ensure_ascii=False,indent=2))
        print('Background job launched. Use --status for progress; do not start another daily writer.')


if __name__=='__main__': main()
