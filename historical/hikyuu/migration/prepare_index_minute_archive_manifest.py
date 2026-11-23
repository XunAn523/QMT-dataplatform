"""Pin the reviewed Hikyuu index-minute archive without rescanning HDF5.

The full archive audit already hashed every in-range node.  This step validates
that audit and the reviewed OHLC-exception set, then writes a compact manifest
for one minute period. It is the historical component of the source, not the
complete source through 2026-10-09. It reads ClickHouse only to confirm the
live index identity scope and that the corresponding target scope is empty.
"""
from collections import Counter
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

from audit_index_target_scope import target_filter
from collect_index_day_source import EXPECTED_IDENTITY_SHA256, source_identity
from import_first_daily_batch import durable_json
from import_first_minute_day import COLUMNS, MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


QUALITY_SOURCE = BASE / 'index_archive_quality/run_xe0_kdem'
EXCEPTION_SOURCE = BASE / 'index_archive_ohlc_diagnosis/run_fxxsp158'
EXPECTED_EXCEPTION_SET_SHA256 = '9469eff9beec5c1a36cc72a09b2a5e0445226e16e84114f59bc9df18137ef29c'
EXPECTED_IDENTITIES = 575
CONFIG = {
    '1MIN': dict(table='min_k', uuid='36f0e303-fdde-4568-b45b-6705abd918c6',
                 source_identities=564, missing_identities=11,
                 source_rows=81909661, exception_rows=520),
    '5MIN': dict(table='min5_k', uuid='f3f9abd6-249c-457f-a6a6-7280ac0e3e14',
                 source_identities=565, missing_identities=10,
                 source_rows=16416731, exception_rows=205),
}
ALLOWED_PROBLEMS = {'bad_ohlc', 'ohlc_low_above_close', 'ohlc_high_below_close'}


def validate_quality_report(period, directory=QUALITY_SOURCE):
    expected = CONFIG[period]
    report_path = directory / 'report.json'
    details_path = directory / 'per-index.jsonl'
    report = json.loads(report_path.read_text(encoding='utf-8'))
    raw_details = details_path.read_bytes()
    if (report.get('status') != 'INDEX_ARCHIVE_QUALITY_ISSUES_FOUND_NO_DATABASE_WRITES'
            or report.get('production_writes') is not False
            or report.get('identity_sha256') != EXPECTED_IDENTITY_SHA256
            or int(report.get('index_identities', -1)) != EXPECTED_IDENTITIES):
        raise ValueError('Pinned index archive quality report changed')
    rows = [row for row in (json.loads(line) for line in raw_details.splitlines())
            if row.get('period') == period]
    if len(rows) != EXPECTED_IDENTITIES:
        raise ValueError(period + ' quality identity count changed')
    identities = [(row.get('market'), row.get('code')) for row in rows]
    if len(set(identities)) != len(identities) or identities != sorted(identities):
        raise ValueError(period + ' quality identities are duplicate or unordered')
    statuses = Counter(row.get('status') for row in rows)
    if (statuses != Counter(SCANNED=expected['source_identities'],
                            NODE_MISSING=expected['missing_identities'])):
        raise ValueError(period + ' quality source coverage changed')
    if sum(int(row.get('rows', -1)) for row in rows) != expected['source_rows']:
        raise ValueError(period + ' quality source row count changed')
    for row in rows:
        if row['status'] == 'NODE_MISSING':
            if (int(row.get('rows', -1)) != 0 or row.get('source_sha256') is not None
                    or row.get('problems') or row.get('first') is not None
                    or row.get('last') is not None):
                raise ValueError('Invalid missing-node quality record')
            continue
        digest = row.get('source_sha256')
        if (not isinstance(digest, str) or re.fullmatch(r'[0-9a-f]{64}', digest) is None
                or int(row['rows']) <= 0 or row.get('first') is None
                or row.get('last') is None):
            raise ValueError('Incomplete scanned-node quality record')
        problems = {name: int(value) for name, value in row['problems'].items()}
        if any(value for name, value in problems.items()
               if name not in ALLOWED_PROBLEMS):
            raise ValueError('Archive has a problem outside the reviewed OHLC exception set')
        if (problems.get('bad_ohlc', 0)
                != problems.get('ohlc_low_above_close', 0)
                + problems.get('ohlc_high_below_close', 0)):
            raise ValueError('Archive OHLC exception counts are inconsistent')
    if sum(int(row['problems'].get('bad_ohlc', 0)) for row in rows) != expected['exception_rows']:
        raise ValueError(period + ' reviewed OHLC exception count changed')
    return rows, hashlib.sha256(raw_details).hexdigest()


def validate_exceptions(period, quality_rows, directory=EXCEPTION_SOURCE):
    expected = CONFIG[period]
    report = json.loads((directory / 'report.json').read_text(encoding='utf-8'))
    raw = (directory / 'exceptions.jsonl').read_bytes()
    if (report.get('status') != 'INDEX_ARCHIVE_OHLC_EXCEPTIONS_DIAGNOSED_NO_WRITES'
            or report.get('production_writes') is not False
            or report.get('identity_sha256') != EXPECTED_IDENTITY_SHA256
            or report.get('exceptions_sha256') != EXPECTED_EXCEPTION_SET_SHA256
            or hashlib.sha256(raw).hexdigest() != EXPECTED_EXCEPTION_SET_SHA256
            or int(report.get('exception_rows', -1)) != 725):
        raise ValueError('Pinned index archive exception set changed')
    rows = [row for row in (json.loads(line) for line in raw.splitlines())
            if row.get('period') == period]
    if len(rows) != expected['exception_rows']:
        raise ValueError(period + ' exception detail count changed')
    expected_counts = {(row['market'], row['code']):
                       int(row['problems'].get('bad_ohlc', 0))
                       for row in quality_rows}
    actual_counts = Counter((row.get('market'), row.get('code')) for row in rows)
    if (set(actual_counts) - set(expected_counts)
            or any(actual_counts[identity] != count
                   for identity, count in expected_counts.items())):
        raise ValueError(period + ' exception details disagree with the quality audit')
    content = b''.join((json.dumps(row, separators=(',', ':')) + '\n').encode()
                       for row in rows)
    return content, hashlib.sha256(content).hexdigest()


def build_manifest(period, quality_rows):
    output = []
    for row in quality_rows:
        problems = row.get('problems') or {}
        record = dict(period=period, market=row['market'], code=row['code'],
                      status=row['status'], rows=int(row['rows']),
                      first=row.get('first'), last=row.get('last'),
                      source_sha256=row.get('source_sha256'),
                      exception_rows=int(problems.get('bad_ohlc', 0)))
        output.append((json.dumps(record, separators=(',', ':')) + '\n').encode())
    content = b''.join(output)
    return content, hashlib.sha256(content).hexdigest()


def durable_bytes(path, content):
    with path.open('wb') as stream:
        stream.write(content)
        stream.flush()
        os.fsync(stream.fileno())


def target_state(db, period, keys):
    expected = CONFIG[period]
    table = expected['table']
    schema = db.rows("SELECT engine,create_table_query,uuid FROM system.tables "
                     "WHERE database='hku_data' AND name='" + table + "'")
    columns = db.rows("SELECT name,type FROM system.columns WHERE database='hku_data' "
                      "AND `table`='" + table + "' ORDER BY position")
    if (len(schema) != 1 or schema[0]['engine'] != 'MergeTree'
            or schema[0]['uuid'] != expected['uuid']
            or 'ORDER BY (market, code, date)' not in schema[0]['create_table_query']
            or [(row['name'], row['type']) for row in columns] != COLUMNS):
        raise ValueError('Live ' + table + ' schema changed')
    mutations = db.rows("SELECT count() AS n FROM system.mutations WHERE database='hku_data' "
                        "AND `table`='" + table + "' AND NOT is_done")
    if len(mutations) != 1 or int(mutations[0]['n']):
        raise ValueError('Pending mutation on ' + table)
    scope = target_filter(keys)
    counts = db.rows("SELECT count() AS rows,uniqExact(tuple(market,code)) AS identities "
                     "FROM hku_data." + table + " WHERE (market,code) IN " + scope,
                     target_scan=True)
    if len(counts) != 1:
        raise ValueError('Unexpected target count result')
    return dict(table=table, rows=int(counts[0]['rows']),
                identities=int(counts[0]['identities']))


def console(report):
    names = ('status', 'production_writes', 'period', 'source_identities',
             'missing_identities', 'source_rows', 'exception_rows',
             'manifest_sha256', 'exceptions_sha256', 'target_rows',
             'report_directory')
    summary = {name: report[name] for name in names if name in report}
    if 'error' in report:
        summary['error'] = report['error']
    print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)


def run(period):
    parent = BASE / 'index_minute_archive_manifest'
    parent.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix=period.lower() + '_', dir=parent))
    os.chmod(out, 0o755)
    report = dict(status='STARTED', production_writes=False, period=period,
                  report_directory=str(out))
    try:
        quality_rows, quality_sha = validate_quality_report(period)
        exceptions, exceptions_sha = validate_exceptions(period, quality_rows)
        manifest, manifest_sha = build_manifest(period, quality_rows)
        auth = json.loads(subprocess.check_output(
            ['sudo', '-n', 'python3', '-c', READER], text=True))
        db = MinuteDB(auth)
        keys, identity_sha = source_identity(db)
        if identity_sha != EXPECTED_IDENTITY_SHA256:
            raise ValueError('Live index identity scope changed')
        target = target_state(db, period, keys)
        if target['rows'] or target['identities']:
            raise ValueError('Live index target scope is no longer empty')
        durable_bytes(out / 'manifest.jsonl', manifest)
        durable_bytes(out / 'exceptions.jsonl', exceptions)
        expected = CONFIG[period]
        report.update(status='INDEX_' + period + '_ARCHIVE_MANIFEST_VERIFIED_NO_WRITES',
                      source_identities=expected['source_identities'],
                      missing_identities=expected['missing_identities'],
                      source_rows=expected['source_rows'],
                      exception_rows=expected['exception_rows'],
                      manifest_sha256=manifest_sha,
                      exceptions_sha256=exceptions_sha,
                      quality_details_sha256=quality_sha,
                      identity_sha256=identity_sha,
                      target_rows=target['rows'], target_table=target['table'],
                      conversion=dict(prices='stored integer values',
                                      amount='transAmount * 1000',
                                      volume='transCount * 1000'),
                      source_policy=('Preserve stored HDF5 values, including the reviewed '
                                     'close-outside-range exceptions.'),
                      limitations=('The archive ends before 2026-10-09 for many identities; '
                                   'a separately pinned official TDX tail is required before '
                                   'building the complete import candidate.'))
        return report
    except Exception as exc:
        report.update(status='INDEX_' + period + '_ARCHIVE_MANIFEST_STOPPED',
                      error=str(exc))
        raise
    finally:
        durable_json(out / 'report.json', report)
        console(report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--period', choices=CONFIG, default='1MIN')
    args = parser.parse_args()
    run(args.period)


if __name__ == '__main__':
    main()
