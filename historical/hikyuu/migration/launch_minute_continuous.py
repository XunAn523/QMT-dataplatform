"""Start or inspect the bounded QMT minute writer without storing credentials."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from import_first_daily_batch import durable_json
from import_minute_range import END, dates
from launch_daily_continuous import alive, start_ticks
from probe_qmt_920680 import ROOT, READER
from test_qmt_isolated import BASE


def main():
    import fcntl
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--status',action='store_true')
    parser.add_argument('--start',default='2024-03-08')
    args=parser.parse_args()
    latest=BASE/'latest_minute_continuous.json'
    if args.status:
        if not latest.exists(): print('No minute job recorded.'); return
        job=json.loads(latest.read_text())
        job['process_alive']=alive(job)
        progress=Path(job['job_directory'])/'progress.json'
        if progress.exists(): job['progress']=json.loads(progress.read_text())
        if not job['process_alive'] and job.get('progress',{}).get('status') not in ('RANGE_FINISHED','RANGE_STOPPED'):
            job['attention']='Process exited before final report; inspect job.log and per-day attempt markers.'
        print(json.dumps(job,ensure_ascii=False,indent=2))
        return
    dates(args.start,END)
    with (BASE/'minute-launch.lock').open('a') as launch_lock:
        fcntl.flock(launch_lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if latest.exists() and alive(json.loads(latest.read_text())):
            raise RuntimeError('A minute job is already running')
        if subprocess.check_output(['git','branch','--show-current'],cwd=ROOT,text=True).strip()!='dev':
            raise RuntimeError('Expected existing dev branch; no switch performed')
        commit=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip()
        auth=subprocess.check_output(['sudo','-n','python3','-c',READER],text=True)
        json.loads(auth)
        out=Path(tempfile.mkdtemp(prefix='minute_continuous_',dir=BASE))
        code=out/'code'
        code.mkdir()
        for source_file in Path(__file__).resolve().parent.glob('*.py'):
            shutil.copyfile(source_file,code/source_file.name)
        durable_json(out/'progress.json',dict(status='STARTING',start=args.start,end=END))
        with (out/'job.log').open('ab',buffering=0) as log:
            process=subprocess.Popen([sys.executable,'-u',str(code/'import_minute_range.py'),
                '--start',args.start,'--end',END,'--auth-stdin','--job-dir',str(out)],
                stdin=subprocess.PIPE,stdout=log,stderr=subprocess.STDOUT,cwd=ROOT,start_new_session=True)
        try:
            job=dict(pid=process.pid,start_ticks=start_ticks(process.pid),commit=commit,
                     job_directory=str(out),log=str(out/'job.log'),start=args.start,end=END)
            durable_json(latest,job)
            process.stdin.write((auth.strip()+'\n').encode())
            process.stdin.close()
        except BaseException:
            process.terminate()
            process.wait(timeout=15)
            raise
        print(json.dumps(job,ensure_ascii=False,indent=2))
        print('Minute background job launched. Use --status or tail its log; do not start another writer.')


if __name__=='__main__': main()
