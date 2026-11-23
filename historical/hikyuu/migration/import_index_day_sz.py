"""Stage and append the pinned SZ daily-index candidate with exact verification.

``preflight`` is read-only. ``build`` writes only the dedicated staging table.
``publish`` appends the verified staging rows to the live day_k table only when
the complete approved SZ index scope is still empty.  Durable attempt markers
prevent blind retries after an uncertain write outcome.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile
import uuid

from audit_index_day_composed_source import TARGET_FIELDS, compare
from audit_index_target_scope import DAY_COLUMNS, target_filter
from collect_index_day_source import EXPECTED_IDENTITY_SHA256, source_identity
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


SOURCE = BASE / 'index_day_composed_source/run_gx4d5kvz'
EXPECTED_FULL_ROWS = 352264
EXPECTED_FULL_SHA256 = 'd641b2fb25e18772c9a9f242590e8f2873151900fe25606c752c13b3f0ac1c2b'
EXPECTED_SOURCE_STATUS = 'INDEX_DAY_COMPOSED_SOURCE_TARGET_DIFFERENCES_NO_WRITES'
EXPECTED_SZ_ROWS = 220672
EXPECTED_COMPARISON = dict(exact=130483, missing=220672,
                           conflicting=1109, unexpected=12)
LIVE_TABLE = 'day_k'
STAGE_TABLE = 'index_day_sz_stage_20261015'
FIELDS = ('market', 'code', 'date', *TARGET_FIELDS)
DATE_MIN, DATE_MAX = 1709740800, 1791561599  # 2024-03-07 through 2026-10-09 Asia/Shanghai
LIVE_UUID = '8544940e-4eba-4025-afe0-a9ed85df660f'
CONTROL = BASE / 'index_day_sz_import'


def load_source():
    report = json.loads((SOURCE / 'report.json').read_text(encoding='utf-8'))
    content = (SOURCE / 'candidate.jsonl').read_bytes()
    digest = hashlib.sha256(content).hexdigest()
    if (report.get('status') != EXPECTED_SOURCE_STATUS
            or digest != EXPECTED_FULL_SHA256 or report.get('candidate_sha256') != digest
            or int(report.get('candidate_rows', -1)) != EXPECTED_FULL_ROWS
            or report.get('identity_sha256') != EXPECTED_IDENTITY_SHA256
            or report.get('production_writes') is not False
            or report.get('comparison', {}).get('counts') != EXPECTED_COMPARISON):
        raise ValueError('Pinned composed daily-index source changed')
    selected, rows, seen = [], {}, set()
    for line in content.splitlines():
        row = json.loads(line)
        if set(row) != set(FIELDS):
            raise ValueError('Unexpected candidate fields')
        if row['market'] != 'SZ':
            continue
        if re.fullmatch(r'\d{6}', row['code']) is None:
            raise ValueError('Unsafe SZ index code')
        row = {name: (row[name] if name in ('market', 'code') else int(row[name]))
               for name in FIELDS}
        key = (row['market'], row['code'], row['date'])
        if key in seen or not DATE_MIN <= row['date'] <= DATE_MAX:
            raise ValueError('Duplicate or out-of-range SZ daily-index key')
        if (not 0 < row['low'] <= min(row['open'], row['close'])
                or row['high'] < max(row['open'], row['close'])
                or max(row[name] for name in TARGET_FIELDS[:4]) > 2**32 - 1
                or min(row[name] for name in TARGET_FIELDS) < 0
                or max(row['amount'], row['volume']) > 2**64 - 1):
            raise ValueError('Invalid SZ daily-index candidate values')
        seen.add(key)
        rows[key] = {name: row[name] for name in TARGET_FIELDS}
        selected.append((json.dumps(row, separators=(',', ':')) + '\n').encode())
    output = b''.join(selected)
    if len(rows) != EXPECTED_SZ_ROWS:
        raise ValueError('Pinned SZ daily-index row count changed')
    return output, rows, hashlib.sha256(output).hexdigest()


def schema(db, table):
    return db.rows("SELECT engine,create_table_query,uuid FROM system.tables "
                   "WHERE database='hku_data' AND name='" + table + "'")


def columns(db, table):
    return [(row['name'], row['type']) for row in db.rows(
        "SELECT name,type FROM system.columns WHERE database='hku_data' AND `table`='"
        + table + "' ORDER BY position")]


def validate_schema(db, table, expected_uuid=None):
    definition = schema(db, table)
    if (len(definition) != 1 or definition[0]['engine'] != 'MergeTree'
            or 'PARTITION BY market' not in definition[0]['create_table_query']
            or 'ORDER BY (market, code, date)' not in definition[0]['create_table_query']
            or columns(db, table) != DAY_COLUMNS
            or (expected_uuid is not None and definition[0]['uuid'] != expected_uuid)):
        raise ValueError('Unexpected schema for hku_data.' + table)
    return definition[0]


def table_rows(db, table, keys):
    if table not in (LIVE_TABLE, STAGE_TABLE):
        raise ValueError('Unsafe daily-index table')
    scope = target_filter(keys)
    query = ("SELECT market,code,groupArray(tuple(toUnixTimestamp(date),open,high,low,close,"
             "amount,volume)) AS bars FROM hku_data." + table
             + " WHERE date>=toDateTime('2024-03-07 00:00:00') "
             "AND date<toDateTime('2026-10-10 00:00:00') AND (market,code) IN "
             + scope + ' GROUP BY market,code ORDER BY market,code')
    result = {}
    for group in db.rows(query):
        for bar in group['bars']:
            key = (group['market'], group['code'], int(bar[0]))
            if key in result:
                raise ValueError('Duplicate row in hku_data.' + table)
            result[key] = dict(zip(TARGET_FIELDS, map(int, bar[1:])))
    return result


def table_count(db, table):
    if table not in (LIVE_TABLE, STAGE_TABLE):
        raise ValueError('Unsafe daily-index table')
    rows = db.rows('SELECT count() AS n FROM hku_data.' + table)
    if len(rows) != 1:
        raise ValueError('Unexpected table count result for hku_data.' + table)
    return int(rows[0]['n'])


def create_stage(db):
    ddl = ("CREATE TABLE hku_data." + STAGE_TABLE
           + " (`market` FixedString(2),`code` FixedString(6),`date` DateTime,"
           "`open` UInt32,`high` UInt32,`low` UInt32,`close` UInt32,"
           "`amount` UInt64,`volume` UInt64) ENGINE=MergeTree PARTITION BY market "
           "ORDER BY (market,code,date) SETTINGS index_granularity=2048")
    db.request(ddl, write=True, query_id='hikyuu-index-day-stage-create-' + uuid.uuid4().hex)


def pending_mutations(db, table):
    rows = db.rows("SELECT count() AS n FROM system.mutations WHERE database='hku_data' "
                   "AND `table`='" + table + "' AND NOT is_done")
    return len(rows) != 1 or int(rows[0]['n']) != 0


def compact_comparison(expected, actual):
    report, _ = compare(expected, actual)
    return report['counts']


def console(report):
    names = ('status', 'production_writes', 'mode', 'source_rows',
             'source_sha256', 'stage_rows', 'live_rows', 'report_directory')
    summary = {name: report.get(name) for name in names if name in report}
    if 'error' in report:
        summary['error'] = report['error']
    print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)


def run(mode):
    CONTROL.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix=mode + '_', dir=CONTROL))
    report = dict(status='STARTED', production_writes=False, mode=mode,
                  report_directory=str(out))
    try:
        content, expected, source_hash = load_source()
        auth = json.loads(subprocess.check_output(
            ['sudo', '-n', 'python3', '-c', READER], text=True))
        db = MinuteDB(auth)
        keys, identity_hash = source_identity(db)
        if identity_hash != EXPECTED_IDENTITY_SHA256:
            raise ValueError('Live index identity scope changed')
        sz_keys = [key for key in keys if key[0] == 'SZ']
        validate_schema(db, LIVE_TABLE, LIVE_UUID)
        if pending_mutations(db, LIVE_TABLE):
            raise ValueError('Pending day_k mutation')
        live = table_rows(db, LIVE_TABLE, sz_keys)
        live_counts = compact_comparison(expected, live)
        report.update(source_rows=len(expected), source_sha256=source_hash,
                      live_rows=len(live), live_comparison=live_counts)
        definitions = schema(db, STAGE_TABLE)
        stage = {}
        stage_total = 0
        if definitions:
            validate_schema(db, STAGE_TABLE)
            if pending_mutations(db, STAGE_TABLE):
                raise ValueError('Pending staging-table mutation')
            stage = table_rows(db, STAGE_TABLE, sz_keys)
            stage_total = table_count(db, STAGE_TABLE)
            if stage_total != len(stage):
                raise ValueError('Staging table contains rows outside the approved SZ scope')
        report.update(stage_rows=len(stage),
                      stage_total_rows=stage_total,
                      stage_comparison=compact_comparison(expected, stage))
        if mode == 'preflight':
            if live and live != expected:
                raise ValueError('Live SZ index scope is partial or conflicting')
            if stage and stage != expected:
                raise ValueError('Existing staging table is partial or conflicting')
            report['status'] = ('INDEX_DAY_SZ_ALREADY_PUBLISHED_VERIFIED_NO_WRITES'
                                if live == expected else
                                'INDEX_DAY_SZ_PREFLIGHT_VERIFIED_NO_WRITES')
            return report
        if mode == 'build':
            if live:
                raise ValueError('Live SZ index scope is no longer empty')
            if stage == expected:
                report['status'] = 'INDEX_DAY_SZ_STAGE_ALREADY_BUILT_VERIFIED'
                return report
            if stage:
                raise ValueError('Existing staging table is partial or conflicting')
            marker = CONTROL / 'build-attempt.json'
            if marker.exists():
                raise ValueError('Earlier stage insert attempt exists; inspect before retry')
            if not definitions:
                report['production_writes'] = True
                create_stage(db)
                validate_schema(db, STAGE_TABLE)
            if pending_mutations(db, STAGE_TABLE):
                raise ValueError('Pending staging-table mutation before insert')
            stage = table_rows(db, STAGE_TABLE, sz_keys)
            stage_total = table_count(db, STAGE_TABLE)
            if stage or stage_total:
                raise ValueError('Staging table changed before insert')
            candidate_path = out / 'sz-candidate.jsonl'
            candidate_path.write_bytes(content)
            marker_data = dict(status='SEND_PENDING_OR_ATTEMPTED', rows=len(expected),
                               source_sha256=source_hash, report_directory=str(out),
                               query_id='hikyuu-index-day-sz-build-' + uuid.uuid4().hex)
            durable_json(marker, marker_data)
            report['production_writes'] = True
            db.request("INSERT INTO hku_data." + STAGE_TABLE + " ("
                       + ','.join(FIELDS) + ") FORMAT JSONEachRow\n" + content.decode(),
                       write=True, query_id=marker_data['query_id'])
            stage = table_rows(db, STAGE_TABLE, sz_keys)
            stage_total = table_count(db, STAGE_TABLE)
            if stage != expected or stage_total != len(expected):
                raise ValueError('Staging exact readback failed; do not retry')
            report.update(status='INDEX_DAY_SZ_STAGE_BUILT_AND_VERIFIED',
                          stage_rows=len(stage),
                          stage_total_rows=stage_total,
                          stage_comparison=compact_comparison(expected, stage))
            return report
        if mode == 'publish':
            if stage != expected:
                raise ValueError('Verified staging rows are absent or changed')
            if live == expected:
                report['status'] = 'INDEX_DAY_SZ_ALREADY_PUBLISHED_VERIFIED'
                return report
            if live:
                raise ValueError('Live SZ index scope is partial or conflicting')
            validate_schema(db, STAGE_TABLE)
            validate_schema(db, LIVE_TABLE, LIVE_UUID)
            if pending_mutations(db, STAGE_TABLE) or pending_mutations(db, LIVE_TABLE):
                raise ValueError('Pending mutation before publish')
            stage = table_rows(db, STAGE_TABLE, sz_keys)
            stage_total = table_count(db, STAGE_TABLE)
            if stage != expected or stage_total != len(expected):
                raise ValueError('Staging table changed before publish')
            live = table_rows(db, LIVE_TABLE, sz_keys)
            if live:
                raise ValueError('Live SZ index scope changed before publish')
            marker = CONTROL / 'publish-attempt.json'
            if marker.exists():
                raise ValueError('Earlier live insert attempt exists; inspect before retry')
            marker_data = dict(status='SEND_PENDING_OR_ATTEMPTED', rows=len(expected),
                               source_sha256=source_hash, report_directory=str(out),
                               query_id='hikyuu-index-day-sz-publish-' + uuid.uuid4().hex)
            durable_json(marker, marker_data)
            report['production_writes'] = True
            db.request("INSERT INTO hku_data." + LIVE_TABLE + " (" + ','.join(FIELDS)
                       + ") SELECT " + ','.join(FIELDS) + " FROM hku_data." + STAGE_TABLE,
                       write=True, query_id=marker_data['query_id'])
            live = table_rows(db, LIVE_TABLE, sz_keys)
            if live != expected:
                raise ValueError('Live exact readback failed; do not retry')
            report.update(status='INDEX_DAY_SZ_PUBLISHED_SQL_VERIFIED',
                          live_rows=len(live),
                          live_comparison=compact_comparison(expected, live))
            return report
        raise ValueError('Unknown mode')
    except Exception as exc:
        report['status'] = 'INDEX_DAY_SZ_STOPPED_REQUIRES_REVIEW'
        report['error'] = str(exc)
        raise
    finally:
        durable_json(out / 'report.json', report)
        console(report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('preflight', 'build', 'publish'))
    args = parser.parse_args()
    if args.mode == 'preflight':
        run(args.mode)
        return
    import fcntl
    lock_path = CONTROL / 'writer.lock'
    CONTROL.mkdir(parents=True, exist_ok=True)
    with lock_path.open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(args.mode)


if __name__ == '__main__':
    main()
