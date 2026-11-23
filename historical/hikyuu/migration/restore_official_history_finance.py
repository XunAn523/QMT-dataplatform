"""Restore pinned official history finance into a shadow table, then atomically swap.

Run preflight, build and switch separately. A failed build/switch must be
inspected, never rerun blindly. The previous production table remains as the
shadow-named backup after a successful switch.
"""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import time
import uuid

from audit_official_history_finance_archives import eligible_entries
from download_official_history_finance import load_pinned_manifest
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from import_official_history_finance_file import (
    COMMON_SHA256, EXPECTED_COLUMNS, EXPECTED_DDL, IMPORTER_SHA256,
    check_schema, encode_rows, send_rowbinary, source_signature, target_signature,
)
from probe_official_history_finance_parse import read_verified_archive, summarize
from probe_qmt_920680 import READER
from review_official_history_finance_anomalies import load_audit, PINNED_AUDIT_DIR
from test_qmt_isolated import BASE, PYTHON


MANIFEST = BASE / 'official_history_manifest_4j9gad4l'
CONTROL = BASE / 'official_history_finance_restore_20261015'
SHADOW = 'historyfinance_restore_20261015'
PRODUCTION = 'historyfinance'
EXPECTED_ROWS = 303597
CHECK_FIELDS = ('rows', 'valid_rows', 'by_market', 'first_report_date',
                'last_report_date', 'min_value_bytes', 'max_value_bytes',
                'row_payload_sha256', 'invalid_count')


def table_meta(db, name):
    if name not in (SHADOW, PRODUCTION):
        raise ValueError('Unexpected table name')
    rows = db.rows("SELECT uuid,engine,create_table_query FROM system.tables "
                   "WHERE database='hku_base' AND name='" + name + "'")
    return rows[0] if len(rows) == 1 else None


def target_groups(db, name):
    if name not in (SHADOW, PRODUCTION):
        raise ValueError('Unexpected table name')
    rows = db.rows('SELECT file_date,count() AS rows FROM hku_base.' + name
                   + ' GROUP BY file_date ORDER BY file_date')
    return {int(row['file_date']): int(row['rows']) for row in rows}


def current_fingerprint(db):
    row = db.rows("SELECT count() AS rows,"
                  "toString(sum(toUInt128(cityHash64(tuple(market,code,report_date,`values`,file_date))))) AS city_sum,"
                  "toString(sum(toUInt128(sipHash64(tuple(market,code,report_date,`values`,file_date))))) AS sip_sum "
                  "FROM hku_base.historyfinance")[0]
    return dict(rows=int(row['rows']), city_sum=row['city_sum'], sip_sum=row['sip_sum'])


def source_reports():
    entries, _ = load_pinned_manifest(MANIFEST)
    reports = load_audit(PINNED_AUDIT_DIR, eligible_entries(entries))
    if len(reports) != 147 or sum(item['rows'] for _, item in reports) != EXPECTED_ROWS:
        raise ValueError('Pinned official source totals changed')
    package = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data'
    if (hashlib.sha256((package / 'common.py').read_bytes()).hexdigest() != COMMON_SHA256
            or hashlib.sha256((package / 'pytdx_finance_to_clickhouse.py').read_bytes()).hexdigest()
            != IMPORTER_SHA256):
        raise ValueError('Installed official finance reader changed')
    return reports


def checked_source(entry, pinned):
    rows = read_verified_archive(entry)
    summary = summarize(rows, entry['file_date'])
    if any(summary[key] != pinned[key] for key in CHECK_FIELDS):
        raise ValueError('Pinned archive parse changed: ' + entry['filename'])
    if summary['invalid_count'] != (summary['identical_duplicates']
                                    + summary['conflicting_duplicates']):
        raise ValueError('Unexpected official source anomaly')
    return rows


def quiet_writers(db):
    active = db.rows("SELECT count() AS n FROM system.processes WHERE "
                     "NOT startsWith(upper(trimLeft(query)),'SELECT ') AND "
                     "positionCaseInsensitive(query,'hku_base.historyfinance')>0")
    if int(active[0]['n']):
        raise ValueError('Active writer of historical-finance table')
    pending = db.rows("SELECT count() AS n FROM system.mutations WHERE database='hku_base' "
                      "AND `table` IN ('" + PRODUCTION + "','" + SHADOW + "') "
                      "AND NOT is_done")
    if int(pending[0]['n']):
        raise ValueError('Historical-finance mutation is still pending')


def assert_shadow_schema(db):
    meta = table_meta(db, SHADOW)
    columns = db.rows("SELECT name,type FROM system.columns WHERE database='hku_base' "
                      "AND `table`='" + SHADOW + "' ORDER BY position")
    expected_ddl = EXPECTED_DDL.replace('hku_base.historyfinance', 'hku_base.' + SHADOW, 1)
    if (meta is None or meta['engine'] != 'MergeTree'
            or meta['create_table_query'] != expected_ddl
            or [(r['name'], r['type']) for r in columns] != EXPECTED_COLUMNS):
        raise ValueError('Shadow table schema differs from pinned official schema')
    return meta


def read_report(path, status):
    data = json.loads(path.read_text(encoding='utf-8'))
    expected_writes = status != 'RESTORE_PREFLIGHT_VERIFIED_NO_WRITES'
    if data.get('status') != status or data.get('production_writes') is not expected_writes:
        raise ValueError('Earlier restore receipt is absent or incomplete')
    return data


def preflight(db, reports):
    check_schema(db)
    meta = table_meta(db, PRODUCTION)
    quiet_writers(db)
    if table_meta(db, SHADOW) is not None:
        raise ValueError('Restore shadow table already exists; inspect before continuing')
    checked = 0
    for entry, pinned in reports:
        checked += len(checked_source(entry, pinned))
    if checked != EXPECTED_ROWS:
        raise ValueError('Official source row total changed')
    before = target_groups(db, PRODUCTION)
    fingerprint = current_fingerprint(db)
    if sum(before.values()) != fingerprint['rows']:
        raise ValueError('Production rows changed during preflight')
    if fingerprint['rows'] == EXPECTED_ROWS:
        raise ValueError('Target has expected count; run full audit before restore')
    result = dict(status='RESTORE_PREFLIGHT_VERIFIED_NO_WRITES', production_writes=False,
                  source_files=len(reports), source_rows=checked,
                  current_rows=fingerprint['rows'], current_fingerprint=fingerprint,
                  current_uuid=meta['uuid'],
                  current_file_dates=len(before), shadow_table='hku_base.' + SHADOW,
                  backup_after_swap='hku_base.' + SHADOW)
    durable_json(CONTROL / 'preflight.json', result)
    return result


def build(db, reports):
    plan = read_report(CONTROL / 'preflight.json', 'RESTORE_PREFLIGHT_VERIFIED_NO_WRITES')
    check_schema(db)
    meta = table_meta(db, PRODUCTION)
    quiet_writers(db)
    if meta['uuid'] != plan['current_uuid'] or table_meta(db, SHADOW) is not None:
        raise ValueError('Production identity changed or shadow already exists')
    if current_fingerprint(db) != plan['current_fingerprint']:
        raise ValueError('Production content changed since preflight')
    attempt = CONTROL / 'build-attempt.json'
    if attempt.exists():
        raise ValueError('Build was attempted already; inspect before retrying')
    durable_json(attempt, dict(status='BUILD_ATTEMPTED', production_writes=True,
                               started_at=int(time.time()), completed_files=0))
    ddl = EXPECTED_DDL.replace('hku_base.historyfinance', 'hku_base.' + SHADOW, 1)
    db.request(ddl, write=True, query_id='hikyuu-history-restore-create-' + uuid.uuid4().hex)
    stage = assert_shadow_schema(db)
    total = 0
    for index, (entry, pinned) in enumerate(reports, 1):
        rows = checked_source(entry, pinned)
        file_date = entry['file_date']
        if target_signature(db, file_date, SHADOW):
            raise ValueError('Shadow file date already has rows: ' + str(file_date))
        if rows:
            payload = encode_rows(rows, file_date)
            durable_json(attempt, dict(status='BUILD_ATTEMPTED', production_writes=True,
                                       completed_files=index-1, sending_file_date=file_date,
                                       candidate_sha256=hashlib.sha256(payload).hexdigest()))
            send_rowbinary(db, payload, 'hikyuu-history-restore-' + str(file_date) + '-'
                           + uuid.uuid4().hex, table=SHADOW)
        if target_signature(db, file_date, SHADOW) != source_signature(rows, file_date):
            raise ValueError('Shadow file date differs from pinned archive: ' + str(file_date))
        total += len(rows)
        durable_json(attempt, dict(status='BUILD_ATTEMPTED', production_writes=True,
                                   completed_files=index, verified_rows=total))
        if index % 20 == 0 or index == len(reports):
            print(json.dumps(dict(verified_files=index, verified_rows=total)), flush=True)
    if total != EXPECTED_ROWS or sum(target_groups(db, SHADOW).values()) != total:
        raise ValueError('Shadow table total differs from pinned archive')
    if assert_shadow_schema(db)['uuid'] != stage['uuid']:
        raise ValueError('Shadow table identity changed during build')
    result = dict(status='RESTORE_SHADOW_BUILT_AND_VERIFIED', production_writes=True,
                  source_files=len(reports), source_rows=total, shadow_uuid=stage['uuid'],
                  shadow_table='hku_base.' + SHADOW, current_uuid=meta['uuid'],
                  current_rows=plan['current_rows'])
    durable_json(CONTROL / 'build.json', result)
    return result


def switch(db, reports):
    plan = read_report(CONTROL / 'preflight.json', 'RESTORE_PREFLIGHT_VERIFIED_NO_WRITES')
    built = read_report(CONTROL / 'build.json', 'RESTORE_SHADOW_BUILT_AND_VERIFIED')
    if (CONTROL / 'switch-attempt.json').exists():
        raise ValueError('Switch was attempted already; inspect table UUIDs before retrying')
    check_schema(db)
    meta = table_meta(db, PRODUCTION)
    stage = assert_shadow_schema(db)
    quiet_writers(db)
    if meta['uuid'] != plan['current_uuid'] or stage['uuid'] != built['shadow_uuid']:
        raise ValueError('Table identity changed since shadow build')
    if current_fingerprint(db) != plan['current_fingerprint']:
        raise ValueError('Production content changed since preflight')
    matched = 0
    expected_groups = {}
    for entry, pinned in reports:
        rows = checked_source(entry, pinned)
        file_date = entry['file_date']
        expected = source_signature(rows, file_date)
        if target_signature(db, file_date, SHADOW) != expected:
            raise ValueError('Shadow differs from pinned source: ' + str(file_date))
        if rows:
            expected_groups[file_date] = len(rows)
        matched += len(rows)
    if matched != EXPECTED_ROWS or target_groups(db, SHADOW) != expected_groups:
        raise ValueError('Shadow has unexpected file dates or counts')
    quiet_writers(db)
    if current_fingerprint(db) != plan['current_fingerprint']:
        raise ValueError('Production content changed before swap')
    durable_json(CONTROL / 'switch-attempt.json',
                 dict(status='SWITCH_ATTEMPTED', production_writes=True,
                      old_uuid=meta['uuid'], restored_uuid=stage['uuid']))
    db.request('EXCHANGE TABLES hku_base.' + PRODUCTION + ' AND hku_base.' + SHADOW,
               write=True, query_id='hikyuu-history-restore-swap-' + uuid.uuid4().hex)
    restored = table_meta(db, PRODUCTION)
    backup = table_meta(db, SHADOW)
    if (restored is None or backup is None or restored['uuid'] != stage['uuid']
            or backup['uuid'] != meta['uuid']
            or target_groups(db, PRODUCTION) != expected_groups
            or sum(target_groups(db, SHADOW).values()) != plan['current_rows']):
        raise ValueError('Post-swap identities/counts differ; inspect, do not rerun')
    result = dict(status='RESTORED_SQL_VERIFIED', production_writes=True,
                  restored_rows=matched, restored_files=len(reports),
                  restored_uuid=restored['uuid'], backup_table='hku_base.' + SHADOW,
                  backup_rows=plan['current_rows'], backup_uuid=backup['uuid'])
    durable_json(CONTROL / 'switch.json', result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('phase', choices=('preflight', 'build', 'switch'))
    args = parser.parse_args()
    CONTROL.mkdir(parents=True, exist_ok=True)
    import fcntl
    with (CONTROL / 'restore.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
        db = MinuteDB(auth)
        reports = source_reports()
        result = {'preflight': preflight, 'build': build, 'switch': switch}[args.phase](db, reports)
        print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
