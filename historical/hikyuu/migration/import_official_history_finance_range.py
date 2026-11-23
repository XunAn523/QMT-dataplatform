"""Import the pinned official finance archives sequentially, stopping on uncertainty."""
import argparse
import json
from pathlib import Path
import sys
import time

from audit_official_history_finance_archives import eligible_entries
from download_official_history_finance import load_pinned_manifest
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from import_official_history_finance_file import process
from review_official_history_finance_anomalies import load_audit, PINNED_AUDIT_DIR
from test_qmt_isolated import BASE


FIRST_VERIFIED_FILE = 20240331
ACCEPTED = {'IMPORTED_SQL_VERIFIED', 'ALREADY_PRESENT_SQL_VERIFIED',
            'EMPTY_OFFICIAL_ARCHIVE_NO_INSERT'}


def selected_reports(reports, start_file_date):
    dates = [entry['file_date'] for entry, _ in reports]
    if start_file_date not in dates:
        raise ValueError('Start file date is absent from the pinned manifest')
    return [(entry, audit) for entry, audit in reports
            if entry['file_date'] >= start_file_date
            and entry['file_date'] != FIRST_VERIFIED_FILE]


def run(db, reports, start_file_date, job_dir):
    first = [(entry, audit) for entry, audit in reports
             if entry['file_date'] == FIRST_VERIFIED_FILE]
    if len(first) != 1:
        raise ValueError('Pinned first-file receipt is missing')
    pending = selected_reports(reports, start_file_date)
    progress_path = Path(job_dir) / 'progress.json'
    progress = dict(status='STARTING', start_file_date=start_file_date,
                    requested_files=len(pending), completed_files=0,
                    inserted_files=0, already_present_files=0, empty_files=0,
                    new_rows=0, production_writes=False)
    durable_json(progress_path, progress)
    started = time.monotonic()
    try:
        gate = process(db, *first[0], execute=False)
        if gate['status'] != 'ALREADY_PRESENT_SQL_VERIFIED' or gate['source_rows'] != 5291:
            raise ValueError('First historical-finance file no longer matches its verified receipt')
        progress['first_file_gate'] = gate['status']
        for entry, audit in pending:
            progress.update(status='RUNNING', current_file=entry['filename'],
                            current_file_date=entry['file_date'],
                            elapsed_seconds=round(time.monotonic() - started, 1))
            durable_json(progress_path, progress)
            result = process(db, entry, audit, execute=True)
            if result['status'] not in ACCEPTED:
                raise ValueError('Unexpected file result: ' + result['status'])
            progress['completed_files'] += 1
            progress['inserted_files'] += int(result['status'] == 'IMPORTED_SQL_VERIFIED')
            progress['already_present_files'] += int(result['status'] == 'ALREADY_PRESENT_SQL_VERIFIED')
            progress['empty_files'] += int(result['status'] == 'EMPTY_OFFICIAL_ARCHIVE_NO_INSERT')
            progress['new_rows'] += result.get('source_rows', 0) if result['insert_sent_this_run'] else 0
            progress['production_writes'] |= result['insert_sent_this_run']
            progress['last_completed_file'] = entry['filename']
            progress['elapsed_seconds'] = round(time.monotonic() - started, 1)
            durable_json(progress_path, progress)
        progress.update(status='RANGE_FINISHED', current_file=None,
                        current_file_date=None)
    except Exception as exc:
        progress.update(status='RANGE_STOPPED', error=str(exc),
                        elapsed_seconds=round(time.monotonic() - started, 1))
        raise
    finally:
        durable_json(progress_path, progress)
        print(json.dumps(progress, ensure_ascii=False, indent=2), flush=True)


def main():
    import fcntl

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest-dir', type=Path, required=True)
    parser.add_argument('--start-file-date', type=int, required=True)
    parser.add_argument('--job-dir', type=Path, required=True)
    parser.add_argument('--auth-stdin', action='store_true')
    args = parser.parse_args()
    if not args.auth_stdin:
        raise ValueError('Credentials must arrive on the launcher pipe')
    entries, _ = load_pinned_manifest(args.manifest_dir)
    reports = load_audit(PINNED_AUDIT_DIR, eligible_entries(entries))
    auth = json.loads(sys.stdin.readline())
    with (BASE / 'official-history-finance-writer.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(MinuteDB(auth), reports, args.start_file_date, args.job_dir)


if __name__ == '__main__':
    main()
