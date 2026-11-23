"""Parse one verified TDX finance archive with installed Hikyuu; never write DB."""
import argparse
from collections import Counter
import datetime as dt
import hashlib
import json
from pathlib import Path
import shutil
import tempfile
import zipfile

from download_official_history_finance import MANIFEST_SHA256, load_pinned_manifest, validate_archive
from test_qmt_isolated import BASE, PYTHON


def summarize(rows, file_date):
    markets = Counter()
    keys = {}
    report_dates = []
    value_lengths = []
    digest = hashlib.sha256()
    invalid = []
    identical_duplicates = 0
    conflicting_duplicates = 0
    for index, row in enumerate(rows):
        if len(row) != 4:
            invalid.append(dict(index=index, reason='tuple_length'))
            continue
        header_date, market_code, report_date, values = row
        if (header_date != file_date or not isinstance(market_code, str)
                or len(market_code) != 8 or market_code[:2] not in ('SH', 'SZ', 'BJ')
                or not market_code[2:].isdigit() or not isinstance(values, bytes)):
            invalid.append(dict(index=index, reason='identity_or_value_type'))
            continue
        try:
            dt.datetime.strptime(str(report_date), '%Y%m%d')
        except ValueError:
            invalid.append(dict(index=index, reason='report_date'))
            continue
        key = (market_code, report_date)
        if key in keys:
            first_index, first_digest = keys[key]
            duplicate_digest = hashlib.sha256(values).hexdigest()
            identical = first_digest == duplicate_digest
            identical_duplicates += int(identical)
            conflicting_duplicates += int(not identical)
            invalid.append(dict(index=index, reason='duplicate_key',
                                market_code=market_code, report_date=report_date,
                                first_index=first_index, identical_payload=identical,
                                first_value_sha256=first_digest,
                                duplicate_value_sha256=duplicate_digest))
            continue
        keys[key] = (index, hashlib.sha256(values).hexdigest())
        markets[market_code[:2]] += 1
        report_dates.append(report_date)
        value_lengths.append(len(values))
        digest.update(f'{market_code}|{report_date}|{len(values)}|'.encode())
        digest.update(values)
    return dict(rows=len(rows), valid_rows=len(keys), by_market=dict(sorted(markets.items())),
                first_report_date=min(report_dates) if report_dates else None,
                last_report_date=max(report_dates) if report_dates else None,
                min_value_bytes=min(value_lengths) if value_lengths else None,
                max_value_bytes=max(value_lengths) if value_lengths else None,
                row_payload_sha256=digest.hexdigest(), invalid_examples=invalid,
                invalid_count=len(invalid), identical_duplicates=identical_duplicates,
                conflicting_duplicates=conflicting_duplicates)


def read_verified_archive(entry):
    """Read exact verified ZIP bytes with Hikyuu's installed official reader."""
    path = BASE / ('official_history_archives_' + MANIFEST_SHA256[:12]) / 'archives' / entry['filename']
    validate_archive(path.read_bytes(), entry)
    member = entry['filename'][:-4] + '.dat'
    from hikyuu.data.common import historyfinancialreader
    with tempfile.TemporaryDirectory(prefix='hikyuu-finance-parse-', dir=BASE) as directory:
        dat_path = Path(directory) / member
        with zipfile.ZipFile(path) as archive, archive.open(member) as source, dat_path.open('wb') as target:
            shutil.copyfileobj(source, target)
        rows = historyfinancialreader(str(dat_path))
    return rows


def parse_verified_archive(entry):
    """Return an audit summary; neither the source archive nor ClickHouse changes."""
    rows = read_verified_archive(entry)
    package = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data'
    common_hash = hashlib.sha256((package / 'common.py').read_bytes()).hexdigest()
    importer_hash = hashlib.sha256((package / 'pytdx_finance_to_clickhouse.py').read_bytes()).hexdigest()
    summary = summarize(rows, entry['file_date'])
    status = ('PARSED_WITH_INVALID_ROWS_REVIEW_REQUIRED' if summary['invalid_count']
              else 'OFFICIAL_HISTORY_PARSED_CANDIDATE_ONLY')
    result = dict(status=status, production_writes=False,
                  filename=entry['filename'], file_date=entry['file_date'],
                  archive_md5=entry['md5'], common_sha256=common_hash,
                  importer_sha256=importer_hash, **summary)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest-dir', type=Path, required=True)
    parser.add_argument('--file-date', type=int, default=20240331)
    args = parser.parse_args()
    entries, _ = load_pinned_manifest(args.manifest_dir)
    selected = [item for item in entries if item['file_date'] == args.file_date]
    if len(selected) != 1:
        raise ValueError('Requested finance file is absent from pinned catalogue')
    print(json.dumps(parse_verified_archive(selected[0]), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
