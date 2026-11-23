"""Audit the pinned HDF5 plus TDX 1-minute index source without DB writes."""
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import tempfile

from collect_index_day_source import EXPECTED_IDENTITY_SHA256, FIELDS
from collect_index_min1_tdx_tail import (
    END, EXPECTED_ARCHIVE_MANIFEST_SHA256, START, load_archive_manifest)
from import_first_daily_batch import durable_json
from probe_index_kline_feasibility import HOST, MODULE_SHA256, PORT
from test_qmt_isolated import BASE


TAIL_SOURCE = BASE / 'official_index_min1_tail/run_j9vvohum'
EXPECTED_CANDIDATE_SHA256 = 'dea3be09bd7aa15fb5a0233124b6f288d50216403fb51abc07d9caaae3936575'
EXPECTED_EXCEPTIONS_SHA256 = '831307a2e9cee65761d1b8b7bd7de7bdeeac84d0d94dad8b2238835c338b2f16'
EXPECTED_TAIL_ROWS = 1486322
EXPECTED_SOURCE_REQUESTS = 2827
EXPECTED_STATUSES = Counter(TAIL_BARS=563, SOURCE_EMPTY=12)
EXPECTED_ROWS_BY_MARKET = {'BJ': 2640, 'SH': 551760, 'SZ': 931922}


def sha256_bytes(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def load_tail_snapshot(directory=TAIL_SOURCE):
    report = json.loads((directory / 'report.json').read_text(encoding='utf-8'))
    raw_details = (directory / 'per-index.jsonl').read_bytes()
    raw_exceptions = (directory / 'ohlc-exceptions.jsonl').read_bytes()
    details = [json.loads(line) for line in raw_details.splitlines()]
    exceptions = [json.loads(line) for line in raw_exceptions.splitlines()]
    identities = [(row.get('market'), row.get('code')) for row in details]
    statuses = Counter(row.get('status') for row in details)
    if (report.get('status')
            != 'OFFICIAL_INDEX_1MIN_TDX_TAIL_CAPTURED_WITH_OHLC_EXCEPTIONS_NO_DATABASE_WRITES'
            or report.get('production_writes') is not False
            or report.get('identity_sha256') != EXPECTED_IDENTITY_SHA256
            or report.get('archive_manifest_sha256')
            != EXPECTED_ARCHIVE_MANIFEST_SHA256
            or report.get('official_module_sha256') != MODULE_SHA256
            or report.get('tdx_host') != HOST or int(report.get('tdx_port', -1)) != PORT
            or report.get('candidate_sha256') != EXPECTED_CANDIDATE_SHA256
            or sha256_bytes(directory / 'candidate.jsonl')
            != EXPECTED_CANDIDATE_SHA256
            or report.get('ohlc_exceptions_sha256') != EXPECTED_EXCEPTIONS_SHA256
            or hashlib.sha256(raw_exceptions).hexdigest()
            != EXPECTED_EXCEPTIONS_SHA256
            or int(report.get('tail_rows', -1)) != EXPECTED_TAIL_ROWS
            or int(report.get('source_requests', -1)) != EXPECTED_SOURCE_REQUESTS
            or report.get('source_statuses') != dict(sorted(EXPECTED_STATUSES.items()))
            or int(report.get('source_errors', -1)) != 0
            or int(report.get('overlap_verified_identities', -1)) != 563
            or int(report.get('ohlc_exception_rows', -1)) != 44
            or int(report.get('ohlc_exception_identities', -1)) != 41
            or report.get('tail_rows_by_market') != EXPECTED_ROWS_BY_MARKET
            or report.get('ohlc_by_clock') != {'1500': 44}
            or statuses != EXPECTED_STATUSES
            or sum(int(row.get('requests', -1)) for row in details)
            != EXPECTED_SOURCE_REQUESTS
            or any(row.get('error') is not None for row in details)
            or len(details) != 575
            or identities != sorted(set(identities))
            or len(exceptions) != 44):
        raise ValueError('Pinned 1-minute TDX snapshot changed')
    return (report, details, exceptions,
            hashlib.sha256(raw_details).hexdigest())


def exception_index(exceptions, datetime_type):
    indexed = {}
    counts = Counter()
    for row in exceptions:
        required = {'market', 'code', 'datetime', 'open', 'high', 'low',
                    'close', 'direction', 'delta', 'relative_ppm'}
        if set(row) != required:
            raise ValueError('Unexpected TDX OHLC exception fields')
        compact = row['datetime']
        epoch = datetime_type(compact).timestamp_utc() // 1000000
        key = (row['market'], row['code'], epoch)
        if key in indexed:
            raise ValueError('Duplicate TDX OHLC exception')
        if row['direction'] == 'close_below_low':
            delta = row['low'] - row['close']
        elif row['direction'] == 'close_above_high':
            delta = row['close'] - row['high']
        else:
            raise ValueError('Unexpected TDX OHLC exception direction')
        relative = round(max(delta, 0) * 1000000 / row['close'], 4)
        if delta <= 0 or row['delta'] != delta or row['relative_ppm'] != relative:
            raise ValueError('TDX OHLC exception calculation changed')
        indexed[key] = row
        counts[(row['market'], row['code'])] += 1
    return indexed, counts


def scan_candidate(path, archive, exceptions, datetime_type):
    start_epoch = datetime_type(START).timestamp_utc() // 1000000
    end_epoch = datetime_type(END).timestamp_utc() // 1000000
    archive_end = {
        key: (datetime_type(row['last']).timestamp_utc() // 1000000
              if row['last'] is not None else None)
        for key, row in archive.items()
    }
    counts, first, last = Counter(), {}, {}
    seen_exceptions = set()
    previous = None
    rows = 0
    with path.open('r', encoding='utf-8') as stream:
        for line in stream:
            row = json.loads(line)
            if list(row) != list(FIELDS):
                raise ValueError('Unexpected TDX candidate fields or order')
            key = (row['market'], row['code'])
            sort_key = (*key, row['date'])
            if key not in archive or previous is not None and sort_key <= previous:
                raise ValueError('TDX candidate is duplicate, unordered, or out of scope')
            previous = sort_key
            values = [row[name] for name in ('date', 'open', 'high', 'low',
                                              'close', 'amount', 'volume')]
            if any(type(value) is not int for value in values):
                raise ValueError('TDX candidate has a non-integer target value')
            if not start_epoch <= row['date'] < end_epoch:
                raise ValueError('TDX candidate timestamp is out of requested range')
            boundary = archive_end[key]
            if boundary is not None and row['date'] <= boundary:
                raise ValueError('TDX candidate overlaps the HDF5 archive')
            if (row['open'] <= 0 or row['high'] < row['open'] or row['low'] <= 0
                    or row['low'] > row['open'] or row['high'] < row['low']
                    or row['close'] <= 0 or row['amount'] < 0 or row['volume'] < 0):
                raise ValueError('TDX candidate has an unreviewed invalid field')
            if (any(row[name] > 2**32 - 1
                    for name in ('open', 'high', 'low', 'close'))
                    or row['amount'] > 2**64 - 1 or row['volume'] > 2**64 - 1):
                raise ValueError('TDX candidate exceeds the target integer type')
            exception_key = (*key, row['date'])
            outside = row['close'] < row['low'] or row['close'] > row['high']
            if outside != (exception_key in exceptions):
                raise ValueError('TDX candidate and OHLC exception set disagree')
            if outside:
                expected = exceptions[exception_key]
                if any(row[name] != expected[name]
                       for name in ('open', 'high', 'low', 'close')):
                    raise ValueError('TDX exception values differ from the candidate')
                seen_exceptions.add(exception_key)
            counts[key] += 1
            first.setdefault(key, row['date'])
            last[key] = row['date']
            rows += 1
    if seen_exceptions != set(exceptions):
        raise ValueError('TDX exception set contains a row absent from the candidate')
    return rows, counts, first, last


def compose_manifest(archive, details, counts, first, last, exception_counts):
    output = []
    coverage = Counter()
    archive_rows = tail_rows = exception_rows = 0
    for detail in details:
        key = (detail['market'], detail['code'])
        source = archive[key]
        actual_tail = counts[key]
        if (detail.get('archive_status') != source['status']
                or detail.get('archive_last') != source['last']
                or int(detail.get('requests', 0)) <= 0
                or detail['rows'] != actual_tail
                or detail.get('first') != first.get(key)
                or detail.get('last') != last.get(key)
                or int(detail.get('ohlc_exception_rows', -1))
                != exception_counts[key]):
            raise ValueError('TDX per-index receipt differs from candidate data')
        if (detail['status'] == 'TAIL_BARS'
                and (not actual_tail or source['status'] != 'SCANNED'
                     or detail.get('overlap_verified') is not True)):
            raise ValueError('TDX tail receipt lacks its archive overlap proof')
        if (detail['status'] == 'SOURCE_EMPTY'
                and (actual_tail or detail.get('overlap_verified') is not False)):
            raise ValueError('Empty TDX receipt is inconsistent')
        has_archive = source['status'] == 'SCANNED'
        if has_archive and actual_tail:
            state = 'COMPOSED'
        elif has_archive:
            state = 'ARCHIVE_ONLY'
        elif actual_tail:
            state = 'TDX_ONLY_RETAINED'
        else:
            state = 'UNAVAILABLE'
        coverage[state] += 1
        archive_rows += int(source['rows'])
        tail_rows += actual_tail
        exception_rows += int(source['exception_rows']) + exception_counts[key]
        output.append(dict(
            market=key[0], code=key[1], coverage=state,
            archive_status=source['status'], archive_rows=int(source['rows']),
            archive_first=source['first'], archive_last=source['last'],
            archive_sha256=source['source_sha256'],
            tail_status=detail['status'], tail_rows=actual_tail,
            tail_first=first.get(key), tail_last=last.get(key),
            archive_ohlc_exceptions=int(source['exception_rows']),
            tail_ohlc_exceptions=exception_counts[key]))
    return output, coverage, archive_rows, tail_rows, exception_rows


def write_manifest(path, rows):
    digest = hashlib.sha256()
    with path.open('wb') as stream:
        for row in rows:
            data = (json.dumps(row, separators=(',', ':')) + '\n').encode()
            stream.write(data)
            digest.update(data)
        stream.flush()
        os.fsync(stream.fileno())
    return digest.hexdigest()


def console(report):
    names = ('status', 'production_writes', 'archive_rows', 'tail_rows',
             'composed_rows', 'coverage', 'archive_ohlc_exception_rows',
             'tail_ohlc_exception_rows', 'combined_ohlc_exception_rows',
             'tail_candidate_sha256', 'tail_exceptions_sha256',
             'composed_manifest_sha256', 'report_directory')
    output = {name: report[name] for name in names if name in report}
    if report.get('gap_examples'):
        output['gap_examples'] = report['gap_examples'][:3]
    if 'error' in report:
        output['error'] = report['error']
    print(json.dumps(output, ensure_ascii=False, indent=2), flush=True)


def main():
    from hikyuu import Datetime

    archive = load_archive_manifest()
    _, details, raw_exceptions, details_sha = load_tail_snapshot()
    exceptions, exception_counts = exception_index(raw_exceptions, Datetime)
    candidate = TAIL_SOURCE / 'candidate.jsonl'
    rows, counts, first, last = scan_candidate(
        candidate, archive, exceptions, Datetime)
    if rows != EXPECTED_TAIL_ROWS:
        raise ValueError('TDX candidate row count changed')
    manifest, coverage, archive_rows, tail_rows, combined_exceptions = compose_manifest(
        archive, details, counts, first, last, exception_counts)
    rows_by_market = {
        market: sum(value for (item_market, _), value in counts.items()
                    if item_market == market)
        for market in ('BJ', 'SH', 'SZ')
    }
    if (archive_rows != 81909661 or tail_rows != EXPECTED_TAIL_ROWS
            or coverage != Counter(COMPOSED=563, ARCHIVE_ONLY=1, UNAVAILABLE=11)
            or combined_exceptions != 564
            or rows_by_market != EXPECTED_ROWS_BY_MARKET):
        raise ValueError('Composed 1-minute source totals changed')
    parent = BASE / 'index_min1_composed_source'
    parent.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='run_', dir=parent))
    os.chmod(out, 0o755)
    manifest_sha = write_manifest(out / 'manifest.jsonl', manifest)
    gaps = [row for row in manifest if row['coverage'] != 'COMPOSED']
    report = dict(
        status='INDEX_1MIN_COMPOSED_SOURCE_VERIFIED_WITH_EXPLICIT_GAPS_NO_WRITES',
        production_writes=False,
        archive_rows=archive_rows, tail_rows=tail_rows,
        composed_rows=archive_rows + tail_rows,
        coverage=dict(sorted(coverage.items())),
        archive_ohlc_exception_rows=520,
        tail_ohlc_exception_rows=len(raw_exceptions),
        combined_ohlc_exception_rows=combined_exceptions,
        tail_candidate_sha256=EXPECTED_CANDIDATE_SHA256,
        tail_exceptions_sha256=EXPECTED_EXCEPTIONS_SHA256,
        tail_details_sha256=details_sha,
        archive_manifest_sha256=EXPECTED_ARCHIVE_MANIFEST_SHA256,
        composed_manifest_sha256=manifest_sha,
        report_directory=str(out),
        gap_examples=[{name: row[name] for name in
                       ('market', 'code', 'coverage', 'archive_last',
                        'tail_status')} for row in gaps[:3]],
        limitations=('Eleven listed identities have neither an HDF5 node nor TDX bars; '
                     'one identity has only its archived range. These gaps stay explicit.'))
    durable_json(out / 'report.json', report)
    console(report)


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        console(dict(status='INDEX_1MIN_COMPOSED_SOURCE_AUDIT_STOPPED',
                     production_writes=False, error=str(exc)[:500]))
        raise SystemExit(1)
