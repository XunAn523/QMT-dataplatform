"""Read-only source/target row differences for selected historical-finance files."""
import json
from pathlib import Path
import subprocess

from audit_official_history_finance_archives import eligible_entries
from download_official_history_finance import load_pinned_manifest
from import_official_history_finance_file import source_signature, target_signature
from import_first_minute_day import MinuteDB
from probe_official_history_finance_parse import read_verified_archive
from probe_qmt_920680 import READER


MANIFEST = Path('/data/projects/test_home/data-platform/artifacts/historical/hikyuu/'
                'migration_20240307/official_history_manifest_4j9gad4l')
DATES = (19911231, 20021231, 20231231, 20260930)


def sample(counter):
    return [dict(market=key[0], code=key[1], report_date=key[2],
                 file_date=key[3], value_bytes=key[4],
                 payload_sha256=key[5], multiplicity=count)
            for key, count in list(counter.items())[:20]]


def main():
    entries, _ = load_pinned_manifest(MANIFEST)
    selected = {entry['file_date']: entry for entry in eligible_entries(entries)
                if entry['file_date'] in DATES}
    if set(selected) != set(DATES):
        raise ValueError('Pinned sample dates changed')
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    result = []
    for date in DATES:
        source = source_signature(read_verified_archive(selected[date]), date)
        target = target_signature(db, date)
        extra, missing = target - source, source - target
        result.append(dict(file_date=date, source_rows=sum(source.values()),
                           target_rows=sum(target.values()), extra_rows=sum(extra.values()),
                           missing_rows=sum(missing.values()), extra_examples=sample(extra),
                           missing_examples=sample(missing)))
    print(json.dumps(dict(status='HISTORY_FINANCE_DRIFT_DIAGNOSED_NO_WRITES',
                          production_writes=False, comparisons=result),
                     ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
