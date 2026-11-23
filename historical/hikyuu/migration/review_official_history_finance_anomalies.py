"""Classify every anomaly in a completed official historical-finance audit.

Only local evidence and verified ZIPs are read; no database connection or write.
"""
import argparse
from collections import Counter
import json
from pathlib import Path
import tempfile

from audit_official_history_finance_archives import eligible_entries
from download_official_history_finance import MANIFEST_SHA256, load_pinned_manifest
from import_first_daily_batch import durable_json
from probe_official_history_finance_parse import parse_verified_archive
from test_qmt_isolated import BASE


PINNED_TOTAL_ROWS = 303597
PINNED_VALID_ROWS = 303505
PINNED_INVALID_FILES = 44
PINNED_AUDIT_DIR = BASE / 'official_history_parse_audit_44c912d37d0e/run_zv9u29_r'


def load_audit(audit_dir, entries):
    audit_dir = Path(audit_dir).resolve()
    if audit_dir != PINNED_AUDIT_DIR.resolve():
        raise ValueError('Expected the reviewed full archive audit directory')
    progress = json.loads((audit_dir / 'progress.json').read_text(encoding='utf-8'))
    if (progress.get('status') != 'AUDIT_REVIEW_REQUIRED'
            or progress.get('production_writes') is not False
            or progress.get('manifest_sha256') != MANIFEST_SHA256
            or progress.get('selected_files') != len(entries)
            or progress.get('completed_files') != len(entries)
            or progress.get('as_of') != 20261015
            or progress.get('report_directory') != str(audit_dir)
            or progress.get('parsed_files') != len(entries)
            or progress.get('failed_files') != 0
            or progress.get('files_with_invalid_rows') != PINNED_INVALID_FILES
            or progress.get('total_rows') != PINNED_TOTAL_ROWS
            or progress.get('valid_rows') != PINNED_VALID_ROWS):
        raise ValueError('Full archive audit receipt changed or is incomplete')
    reports = []
    for entry in entries:
        item = json.loads((audit_dir / 'files' / (str(entry['file_date']) + '.json')).read_text(encoding='utf-8'))
        if (item.get('production_writes') is not False
                or item.get('filename') != entry['filename']
                or item.get('file_date') != entry['file_date']
                or item.get('archive_md5') != entry['md5']
                or item.get('rows', 0) < item.get('valid_rows', 0)
                or item.get('rows', 0) - item.get('valid_rows', 0) != item.get('invalid_count', -1)):
            raise ValueError('Per-file audit evidence changed: ' + entry['filename'])
        reports.append((entry, item))
    if (sum(item['rows'] for _, item in reports) != PINNED_TOTAL_ROWS
            or sum(item['valid_rows'] for _, item in reports) != PINNED_VALID_ROWS
            or sum(bool(item['invalid_count']) for _, item in reports) != PINNED_INVALID_FILES):
        raise ValueError('Per-file audit totals do not match receipt')
    markets = Counter()
    for _, item in reports:
        markets.update(item['by_market'])
    if dict(sorted(markets.items())) != progress.get('by_market'):
        raise ValueError('Per-file market counts do not match receipt')
    return reports


def review(reports, output):
    output.mkdir(parents=True, exist_ok=True)
    details_dir = output / 'files'
    details_dir.mkdir(exist_ok=True)
    reasons = Counter()
    by_market = Counter()
    duplicate_identical = 0
    duplicate_conflicting = 0
    affected = []
    for entry, old in reports:
        if not old['invalid_count']:
            continue
        fresh = parse_verified_archive(entry)
        stable = ('filename', 'file_date', 'archive_md5', 'common_sha256',
                  'importer_sha256', 'rows', 'valid_rows', 'by_market',
                  'first_report_date', 'last_report_date', 'min_value_bytes',
                  'max_value_bytes', 'row_payload_sha256', 'invalid_count')
        if any(fresh[key] != old[key] for key in stable):
            raise ValueError('Archive parse changed since full audit: ' + entry['filename'])
        if len(fresh['invalid_examples']) != fresh['invalid_count']:
            raise ValueError('Anomaly details are incomplete: ' + entry['filename'])
        durable_json(details_dir / (str(entry['file_date']) + '.json'), fresh)
        reasons.update(row['reason'] for row in fresh['invalid_examples'])
        by_market.update(row['market_code'][:2] for row in fresh['invalid_examples']
                         if row.get('market_code'))
        duplicate_identical += fresh['identical_duplicates']
        duplicate_conflicting += fresh['conflicting_duplicates']
        affected.append(dict(filename=entry['filename'], invalid_count=fresh['invalid_count'],
                             identical_duplicates=fresh['identical_duplicates'],
                             conflicting_duplicates=fresh['conflicting_duplicates']))
    report = dict(status='ANOMALIES_CLASSIFIED_NO_DATABASE_WRITES',
                  production_writes=False, report_directory=str(output),
                  affected_files=len(affected), invalid_rows=sum(reasons.values()),
                  reason_counts=dict(sorted(reasons.items())),
                  invalid_by_market=dict(sorted(by_market.items())),
                  identical_duplicates=duplicate_identical,
                  conflicting_duplicates=duplicate_conflicting,
                  files=affected)
    if report['affected_files'] != PINNED_INVALID_FILES or report['invalid_rows'] != PINNED_TOTAL_ROWS - PINNED_VALID_ROWS:
        raise ValueError('Classified anomaly totals differ from full audit')
    durable_json(output / 'report.json', report)
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest-dir', type=Path, required=True)
    parser.add_argument('--audit-dir', type=Path, required=True)
    args = parser.parse_args()
    entries, _ = load_pinned_manifest(args.manifest_dir)
    reports = load_audit(args.audit_dir, eligible_entries(entries))
    root = BASE / ('official_history_anomaly_review_' + MANIFEST_SHA256[:12])
    root.mkdir(exist_ok=True)
    review(reports, Path(tempfile.mkdtemp(prefix='run_', dir=root)))


if __name__ == '__main__':
    main()
