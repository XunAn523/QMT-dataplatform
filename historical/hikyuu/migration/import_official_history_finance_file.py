"""Single-send import of one verified official Hikyuu historical-finance ZIP.

The official reader's raw rows, including duplicate identities, are preserved.
No schema or existing row is changed. An uncertain INSERT is never retried.
"""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile
import urllib.parse
import urllib.request
import uuid

from audit_official_history_finance_archives import eligible_entries
from download_official_history_finance import MANIFEST_SHA256, load_pinned_manifest
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_official_history_finance_parse import read_verified_archive, summarize
from probe_qmt_920680 import READER
from review_official_history_finance_anomalies import load_audit, PINNED_AUDIT_DIR
from test_qmt_isolated import BASE, PYTHON


EXPECTED_DDL = ("CREATE TABLE hku_base.historyfinance (`market` String, `code` String, "
                "`report_date` Int32, `values` String, `file_date` Int32) ENGINE = MergeTree "
                "PARTITION BY market PRIMARY KEY (market, code, report_date) "
                "ORDER BY (market, code, report_date) SETTINGS index_granularity = 1024")
EXPECTED_COLUMNS = [('market', 'String'), ('code', 'String'), ('report_date', 'Int32'),
                    ('values', 'String'), ('file_date', 'Int32')]
COMMON_SHA256 = 'b97b24ff91e734e16f2e1465b545767730bbaf24b3b0cd99cef0954812b82326'
IMPORTER_SHA256 = '7c612e17e79745b9b7f5d75df0f4cf9cf55001eb230b2a5a2bb4f43c503cbbb1'
SOURCE_DIR = BASE / ('official_history_archives_' + MANIFEST_SHA256[:12]) / 'archives'
ALLOWED_TABLES = (
    'historyfinance',
    'historyfinance_restore_20261015',
    'historyfinance_repair_20261016',
)


def encode_varuint(value):
    if value < 0:
        raise ValueError('Negative RowBinary String length')
    result = bytearray()
    while value >= 128:
        result.append((value & 127) | 128)
        value >>= 7
    result.append(value)
    return bytes(result)


def encode_string(value):
    return encode_varuint(len(value)) + value


def encode_rows(rows, file_date):
    result = bytearray()
    for header_date, market_code, report_date, values in rows:
        if (header_date != file_date or not isinstance(market_code, str)
                or len(market_code) != 8 or market_code[:2] not in ('SH', 'SZ', 'BJ')
                or not market_code[2:].isdigit() or not isinstance(values, bytes)
                or not 0 <= report_date < 2147483648):
            raise ValueError('Official finance row has invalid identity or payload')
        result += encode_string(market_code[:2].encode('ascii'))
        result += encode_string(market_code[2:].encode('ascii'))
        result += struct.pack('<i', report_date)
        result += encode_string(values)
        result += struct.pack('<i', file_date)
    return bytes(result)


def source_signature(rows, file_date):
    return Counter((market_code[:2], market_code[2:], int(report_date), file_date,
                    len(values), hashlib.sha256(values).hexdigest())
                   for _, market_code, report_date, values in rows)


def target_signature(db, file_date, table='historyfinance'):
    if table not in ALLOWED_TABLES:
        raise ValueError('Unexpected historical-finance table')
    actual = db.rows("SELECT market,code,report_date,file_date,"
                     "length(`values`) AS value_bytes,"
                     "hex(SHA256(`values`)) AS payload_sha256 "
                     "FROM hku_base." + table + " WHERE file_date=" + str(file_date))
    return Counter((item['market'], item['code'], int(item['report_date']),
                    int(item['file_date']), int(item['value_bytes']),
                    item['payload_sha256'].lower()) for item in actual)


def check_schema(db):
    schema = db.rows("SELECT name,engine,create_table_query FROM system.tables "
                     "WHERE database='hku_base' AND name='historyfinance'")
    columns = db.rows("SELECT name,type,position FROM system.columns "
                      "WHERE database='hku_base' AND `table`='historyfinance' ORDER BY position")
    if (len(schema) != 1 or schema[0]['engine'] != 'MergeTree'
            or schema[0]['create_table_query'] != EXPECTED_DDL
            or [(row['name'], row['type']) for row in columns] != EXPECTED_COLUMNS):
        raise ValueError('Official historical-finance schema changed')
    if int(db.rows("SELECT count() AS n FROM system.mutations WHERE database='hku_base' "
                   "AND table='historyfinance' AND NOT is_done")[0]['n']):
        raise ValueError('Pending historical-finance mutation')
    if db.rows('SELECT timezone() AS tz')[0]['tz'] != 'Asia/Shanghai':
        raise ValueError('ClickHouse timezone changed')
    actual_hash = db.rows("SELECT hex(SHA256('abc')) AS digest")[0]['digest'].lower()
    if actual_hash != hashlib.sha256(b'abc').hexdigest():
        raise ValueError('ClickHouse SHA256 readback differs from Python')
    return schema[0], columns


def classify_target(actual, expected, marker_exists):
    if actual == expected:
        if not marker_exists:
            raise ValueError('Matching rows exist without this import marker')
        return 'ALREADY_PRESENT'
    if actual:
        raise ValueError('Target file date is partial or conflicting')
    if marker_exists:
        raise ValueError('Earlier send attempted; empty target does not allow retry')
    return 'EMPTY'


def send_rowbinary(db, payload, query_id, table='historyfinance'):
    if table not in ALLOWED_TABLES:
        raise ValueError('Unexpected historical-finance table')
    sql = ('INSERT INTO hku_base.' + table + ' '
           '(market,code,report_date,`values`,file_date) FORMAT RowBinary')
    settings = dict(query=sql, query_id=query_id, async_insert=0,
                    wait_end_of_query=1, max_execution_time=600,
                    max_memory_usage=8589934592)
    url = db.auth['url'].rstrip('/') + '/?' + urllib.parse.urlencode(settings)
    request = urllib.request.Request(url, data=payload, method='POST',
             headers={'X-ClickHouse-User': db.auth['usr'],
                      'X-ClickHouse-Key': db.auth['pwd'],
                      'Content-Type': 'application/octet-stream'})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=900) as response:
        return response.read().decode()


def process(db, entry, audit, execute):
    import fcntl

    file_date = entry['file_date']
    control = BASE / 'official_history_finance_production' / str(file_date)
    control.mkdir(parents=True, exist_ok=True)
    with (control / 'writer.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        out = Path(tempfile.mkdtemp(prefix='run_', dir=control))
        report = dict(status='PRECHECK', production_writes=False,
                      insert_sent_this_run=False, filename=entry['filename'],
                      file_date=file_date, report_directory=str(out))
        try:
            package = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data'
            if (hashlib.sha256((package / 'common.py').read_bytes()).hexdigest() != COMMON_SHA256
                    or hashlib.sha256((package / 'pytdx_finance_to_clickhouse.py').read_bytes()).hexdigest() != IMPORTER_SHA256):
                raise ValueError('Installed Hikyuu financial reader/importer changed')
            schema, columns = check_schema(db)
            archive = SOURCE_DIR / entry['filename']
            archive_md5 = hashlib.md5(archive.read_bytes()).hexdigest()
            if archive_md5 != entry['md5']:
                raise ValueError('Pinned finance archive changed')
            rows = read_verified_archive(entry)
            summary = summarize(rows, file_date)
            comparable = ('rows', 'valid_rows', 'by_market', 'first_report_date',
                          'last_report_date', 'min_value_bytes', 'max_value_bytes',
                          'row_payload_sha256', 'invalid_count')
            if any(summary[key] != audit[key] for key in comparable):
                raise ValueError('Official reader output differs from full audit')
            if summary['invalid_count'] != (summary['identical_duplicates']
                                            + summary['conflicting_duplicates']):
                raise ValueError('Source has anomalies other than duplicate keys')
            expected = source_signature(rows, file_date)
            payload = encode_rows(rows, file_date)
            candidate_sha256 = hashlib.sha256(payload).hexdigest()
            with (out / 'candidate.rowbinary').open('wb') as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            report.update(source_rows=len(rows), unique_keys=summary['valid_rows'],
                          identical_duplicates=summary['identical_duplicates'],
                          conflicting_duplicates=summary['conflicting_duplicates'],
                          candidate_bytes=len(payload), candidate_sha256=candidate_sha256,
                          source_archive_md5=archive_md5)
            before = target_signature(db, file_date)
            report['target_rows_before'] = sum(before.values())
            marker = control / 'insert-attempt.json'
            if marker.exists():
                previous = json.loads(marker.read_text(encoding='utf-8'))
                if (previous.get('candidate_sha256') != candidate_sha256
                        or previous.get('source_archive_md5') != archive_md5
                        or previous.get('status') != 'SEND_PENDING_OR_ATTEMPTED'):
                    raise ValueError('Earlier import marker differs from current source')
            if not rows:
                if before or marker.exists():
                    raise ValueError('Empty source has target rows or attempt marker')
                report['status'] = 'EMPTY_OFFICIAL_ARCHIVE_NO_INSERT'
                return report
            state = classify_target(before, expected, marker.exists())
            if state == 'EMPTY' and not execute:
                report['status'] = 'READY_NOT_IMPORTED'
                return report
            if state == 'EMPTY':
                if (check_schema(db) != (schema, columns)
                        or hashlib.md5(archive.read_bytes()).hexdigest() != archive_md5
                        or target_signature(db, file_date)):
                    raise ValueError('Schema, archive or target changed during preflight')
                query_id = 'hikyuu-history-finance-' + str(file_date) + '-' + uuid.uuid4().hex
                durable_json(marker, dict(status='SEND_PENDING_OR_ATTEMPTED',
                                         query_id=query_id, candidate_sha256=candidate_sha256,
                                         source_archive_md5=archive_md5,
                                         report_directory=str(out)))
                report.update(status='INSERT_ATTEMPTED', production_writes=True,
                              insert_sent_this_run=True, query_id=query_id)
                durable_json(out / 'report.json', report)
                print(f'Inserting {len(rows)} official history-finance rows for {file_date}; no automatic retry.', flush=True)
                send_rowbinary(db, payload, query_id)
            after = target_signature(db, file_date)
            if after != expected:
                raise ValueError('Full target multiset/hash readback differs; do not retry')
            if check_schema(db) != (schema, columns):
                raise ValueError('Historical-finance schema changed during import')
            report.update(status='IMPORTED_SQL_VERIFIED' if state == 'EMPTY'
                          else 'ALREADY_PRESENT_SQL_VERIFIED',
                          target_rows_after=sum(after.values()),
                          verification='Exact identity/multiplicity and SHA256 of every binary value via ClickHouse')
        except Exception as exc:
            report['last_successful_stage'] = report['status']
            report.update(status='STOPPED_REQUIRES_REVIEW', error=str(exc))
            raise
        finally:
            durable_json(out / 'report.json', report)
            print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
        return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest-dir', type=Path, required=True)
    parser.add_argument('--file-date', type=int, required=True)
    parser.add_argument('--execute', action='store_true')
    args = parser.parse_args()
    entries, _ = load_pinned_manifest(args.manifest_dir)
    reports = load_audit(PINNED_AUDIT_DIR, eligible_entries(entries))
    matching = [(entry, audit) for entry, audit in reports if entry['file_date'] == args.file_date]
    if len(matching) != 1:
        raise ValueError('Requested file date is absent from pinned official audit')
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    process(MinuteDB(auth), *matching[0], args.execute)


if __name__ == '__main__':
    main()
