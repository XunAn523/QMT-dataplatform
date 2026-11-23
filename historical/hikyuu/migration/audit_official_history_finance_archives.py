"""Audit every verified official finance ZIP through the installed Hikyuu reader.

This only reads local archives and writes evidence files; it never connects to
ClickHouse or treats parsing as approval for database insertion.
"""
import argparse
from collections import Counter
import json
from pathlib import Path
import tempfile

from download_official_history_finance import MANIFEST_SHA256, load_pinned_manifest
from import_first_daily_batch import durable_json
from probe_official_history_finance_parse import parse_verified_archive
from test_qmt_isolated import BASE


AS_OF = 20261015
EXPECTED_FILES = 147
EXPECTED_BYTES = 276025662


def eligible_entries(entries):
    selected = [item for item in entries if item['file_date'] <= AS_OF]
    if len(selected) != EXPECTED_FILES or sum(item['bytes'] for item in selected) != EXPECTED_BYTES:
        raise ValueError('Pinned eligible finance archive set changed')
    return selected


def audit(entries, output):
    output.mkdir(parents=True, exist_ok=True)
    files = output / 'files'
    files.mkdir(exist_ok=True)
    report = dict(status='RUNNING_NO_DATABASE_WRITES', production_writes=False,
                  manifest_sha256=MANIFEST_SHA256, as_of=AS_OF,
                  report_directory=str(output),
                  selected_files=len(entries), completed_files=0,
                  parsed_files=0, files_with_invalid_rows=0, failed_files=0,
                  total_rows=0, valid_rows=0, by_market={}, errors=[])
    durable_json(output / 'progress.json', report)
    markets = Counter()
    for index, entry in enumerate(entries, 1):
        report['current_file'] = entry['filename']
        try:
            result = parse_verified_archive(entry)
            durable_json(files / (str(entry['file_date']) + '.json'), result)
            report['parsed_files'] += 1
            report['total_rows'] += result['rows']
            report['valid_rows'] += result['valid_rows']
            markets.update(result['by_market'])
            if result['invalid_count']:
                report['files_with_invalid_rows'] += 1
            line = dict(index=index, total=len(entries), file=entry['filename'],
                        status=result['status'], rows=result['rows'],
                        invalid_count=result['invalid_count'])
        except Exception as exc:
            error = dict(file=entry['filename'], error=str(exc))
            report['failed_files'] += 1
            report['errors'].append(error)
            line = dict(index=index, total=len(entries), file=entry['filename'],
                        status='PARSE_FAILED_REVIEW_REQUIRED', error=str(exc))
        report['completed_files'] = index
        report['by_market'] = dict(sorted(markets.items()))
        durable_json(output / 'progress.json', report)
        print(json.dumps(line, ensure_ascii=False), flush=True)
    report['status'] = ('AUDIT_REVIEW_REQUIRED' if report['failed_files']
                        or report['files_with_invalid_rows'] else 'ARCHIVES_PARSED_NO_DATABASE_WRITES')
    durable_json(output / 'progress.json', report)
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest-dir', type=Path, required=True)
    args = parser.parse_args()
    entries, _ = load_pinned_manifest(args.manifest_dir)
    selected = eligible_entries(entries)
    root = BASE / ('official_history_parse_audit_' + MANIFEST_SHA256[:12])
    root.mkdir(exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    audit(selected, output)


if __name__ == '__main__':
    main()
