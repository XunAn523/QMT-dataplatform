"""Launch or inspect the pinned official historical-finance import job."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from import_first_daily_batch import durable_json
from launch_daily_continuous import alive, start_ticks
from probe_qmt_920680 import READER, ROOT
from test_qmt_isolated import BASE, PYTHON


MANIFEST_DIR = BASE / 'official_history_manifest_4j9gad4l'
LATEST = BASE / 'latest_official_history_finance.json'


def main():
    import fcntl

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--status', action='store_true')
    parser.add_argument('--start-file-date', type=int, default=19881231)
    args = parser.parse_args()
    if args.status:
        if not LATEST.exists():
            print('No official historical-finance job recorded.')
            return
        job = json.loads(LATEST.read_text(encoding='utf-8'))
        job['process_alive'] = alive(job)
        progress = Path(job['job_directory']) / 'progress.json'
        if progress.exists():
            job['progress'] = json.loads(progress.read_text(encoding='utf-8'))
        if not job['process_alive'] and job.get('progress', {}).get('status') not in ('RANGE_FINISHED', 'RANGE_STOPPED'):
            job['attention'] = 'Process exited before final report; inspect job.log and per-file insert markers.'
        print(json.dumps(job, ensure_ascii=False, indent=2))
        return
    if subprocess.check_output(['git', 'branch', '--show-current'], cwd=ROOT, text=True).strip() != 'dev':
        raise RuntimeError('Expected existing dev branch; no branch switch performed')
    with (BASE / 'official-history-finance-launch.lock').open('a') as launch_lock:
        fcntl.flock(launch_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if LATEST.exists() and alive(json.loads(LATEST.read_text(encoding='utf-8'))):
            raise RuntimeError('An official historical-finance job is already running')
        commit = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
        auth = subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True)
        json.loads(auth)
        job_dir = Path(tempfile.mkdtemp(prefix='official_history_finance_job_', dir=BASE))
        code = job_dir / 'code'
        code.mkdir()
        for source in Path(__file__).resolve().parent.glob('*.py'):
            shutil.copyfile(source, code / source.name)
        durable_json(job_dir / 'progress.json', dict(status='STARTING',
                     start_file_date=args.start_file_date))
        with (job_dir / 'job.log').open('ab', buffering=0) as log:
            process = subprocess.Popen([str(PYTHON), '-u',
                str(code / 'import_official_history_finance_range.py'),
                '--manifest-dir', str(MANIFEST_DIR), '--start-file-date',
                str(args.start_file_date), '--job-dir', str(job_dir), '--auth-stdin'],
                stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT,
                cwd=ROOT, start_new_session=True)
        try:
            job = dict(pid=process.pid, start_ticks=start_ticks(process.pid),
                       commit=commit, job_directory=str(job_dir),
                       log=str(job_dir / 'job.log'),
                       start_file_date=args.start_file_date)
            durable_json(LATEST, job)
            process.stdin.write((auth.strip() + '\n').encode())
            process.stdin.close()
        except BaseException:
            process.terminate()
            process.wait(timeout=15)
            raise
        print(json.dumps(job, ensure_ascii=False, indent=2))
        print('Official historical-finance job launched; use --status or tail its log.')


if __name__ == '__main__':
    main()
