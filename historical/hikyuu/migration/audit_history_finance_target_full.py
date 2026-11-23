"""Read-only full multiset comparison of official finance ZIPs and target rows."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import time

from audit_official_history_finance_archives import eligible_entries
from download_official_history_finance import load_pinned_manifest
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from import_official_history_finance_file import (
    COMMON_SHA256, IMPORTER_SHA256, check_schema, source_signature,
    target_signature,
)
from probe_official_history_finance_parse import read_verified_archive, summarize
from probe_qmt_920680 import READER
from review_official_history_finance_anomalies import load_audit, PINNED_AUDIT_DIR
from test_qmt_isolated import BASE, PYTHON


def target_groups(db):
    rows = db.rows('SELECT file_date,count() AS rows FROM hku_base.historyfinance '
                   'GROUP BY file_date ORDER BY file_date')
    return {int(row['file_date']): int(row['rows']) for row in rows}


def expected_groups(reports):
    return {entry['file_date']: audit['rows'] for entry, audit in reports if audit['rows']}


def audit_target(db, reports, output):
    output.mkdir(parents=True, exist_ok=True)
    progress_path = output / 'progress.json'
    report = dict(status='PRECHECK', production_writes=False,
                  report_directory=str(output), expected_files=len(reports),
                  completed_files=0, matched_files=0, expected_rows=303597,
                  matched_rows=0)
    durable_json(progress_path, report)
    started = time.monotonic()
    try:
        package = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data'
        if (hashlib.sha256((package / 'common.py').read_bytes()).hexdigest() != COMMON_SHA256
                or hashlib.sha256((package / 'pytdx_finance_to_clickhouse.py').read_bytes()).hexdigest() != IMPORTER_SHA256):
            raise ValueError('Installed official finance reader/importer changed')
        check_schema(db)
        expected = expected_groups(reports)
        before = target_groups(db)
        if before != expected:
            raise ValueError('Target file-date counts differ from the pinned full archive audit')
        report.update(status='RUNNING', target_file_dates=len(before),
                      target_rows=sum(before.values()))
        durable_json(progress_path, report)
        for entry, pinned in reports:
            file_date = entry['file_date']
            report['current_file'] = entry['filename']
            report['current_file_date'] = file_date
            durable_json(progress_path, report)
            rows = read_verified_archive(entry)
            summary = summarize(rows, file_date)
            comparable = ('rows', 'valid_rows', 'by_market', 'first_report_date',
                          'last_report_date', 'min_value_bytes', 'max_value_bytes',
                          'row_payload_sha256', 'invalid_count')
            if any(summary[key] != pinned[key] for key in comparable):
                raise ValueError('Official source changed since pinned audit: ' + entry['filename'])
            if summary['invalid_count'] != (summary['identical_duplicates']
                                            + summary['conflicting_duplicates']):
                raise ValueError('Unexpected source anomaly beyond duplicate keys: '
                                 + entry['filename'])
            source = source_signature(rows, file_date)
            target = target_signature(db, file_date)
            if source != target:
                raise ValueError('Target identity, payload SHA256 or duplicate multiplicity differs: '
                                 + entry['filename'] + ' source=' + str(sum(source.values()))
                                 + ' target=' + str(sum(target.values())))
            report['completed_files'] += 1
            report['matched_files'] += 1
            report['matched_rows'] += len(rows)
            report['elapsed_seconds'] = round(time.monotonic() - started, 1)
            durable_json(progress_path, report)
            print(json.dumps(dict(file=entry['filename'], rows=len(rows),
                                  status='EXACT_MULTISET_MATCH'), ensure_ascii=False), flush=True)
        if target_groups(db) != before or sum(before.values()) != report['matched_rows']:
            raise ValueError('Target file-date counts changed during full audit')
        check_schema(db)
        report.update(status='FULL_TARGET_MULTISET_VERIFIED_NO_WRITES',
                      current_file=None, current_file_date=None,
                      limitations='Query-level snapshots; no proof of who wrote the existing rows.')
    except Exception as exc:
        report.update(status='AUDIT_STOPPED_NO_WRITES', error=str(exc),
                      elapsed_seconds=round(time.monotonic() - started, 1))
        raise
    finally:
        durable_json(progress_path, report)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest-dir', type=Path, required=True)
    args = parser.parse_args()
    entries, _ = load_pinned_manifest(args.manifest_dir)
    reports = load_audit(PINNED_AUDIT_DIR, eligible_entries(entries))
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    root = BASE / 'official_history_finance_target_audit'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='full_target_', dir=root))
    audit_target(MinuteDB(auth), reports, output)


if __name__ == '__main__':
    main()
