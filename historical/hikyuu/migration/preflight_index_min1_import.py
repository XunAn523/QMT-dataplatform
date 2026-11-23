"""Preflight the pinned 1-minute index import without database writes."""
from collections import Counter
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import tempfile

from audit_index_min1_composed_source import (
    EXPECTED_CANDIDATE_SHA256, EXPECTED_EXCEPTIONS_SHA256,
    load_tail_snapshot)
from audit_index_target_scope import target_filter
from collect_index_day_source import EXPECTED_IDENTITY_SHA256, source_identity
from collect_index_min1_tdx_tail import (
    EXPECTED_ARCHIVE_MANIFEST_SHA256, load_archive_manifest)
from import_first_daily_batch import durable_json
from import_first_minute_day import COLUMNS, MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


SOURCE = BASE / 'index_min1_composed_source/run_n4ztr54a'
EXPECTED_MANIFEST_SHA256 = '59d226f3b04fa1893a068bcb562c6d000cbd0ccd894de5773f63b34e1d61f411'
EXPECTED_IDENTITIES = 575
EXPECTED_ARCHIVE_ROWS = 81909661
EXPECTED_TAIL_ROWS = 1486322
EXPECTED_ROWS = 83395983
EXPECTED_COVERAGE = Counter(COMPOSED=563, ARCHIVE_ONLY=1, UNAVAILABLE=11)
EXPECTED_EXCEPTIONS = 564
LIVE_TABLE = 'min_k'
LIVE_UUID = '36f0e303-fdde-4568-b45b-6705abd918c6'
STAGE_TABLE = 'index_min1_stage_20261016'
CONTROL = BASE / 'index_min1_import_preflight'
MANIFEST_FIELDS = {
    'market', 'code', 'coverage', 'archive_status', 'archive_rows',
    'archive_first', 'archive_last', 'archive_sha256', 'tail_status',
    'tail_rows', 'tail_first', 'tail_last', 'archive_ohlc_exceptions',
    'tail_ohlc_exceptions'}


def validate_composed(report, raw_manifest, archive, tail_details):
    if (report.get('status')
            != 'INDEX_1MIN_COMPOSED_SOURCE_VERIFIED_WITH_EXPLICIT_GAPS_NO_WRITES'
            or report.get('production_writes') is not False
            or int(report.get('archive_rows', -1)) != EXPECTED_ARCHIVE_ROWS
            or int(report.get('tail_rows', -1)) != EXPECTED_TAIL_ROWS
            or int(report.get('composed_rows', -1)) != EXPECTED_ROWS
            or Counter(report.get('coverage', {})) != EXPECTED_COVERAGE
            or int(report.get('combined_ohlc_exception_rows', -1))
            != EXPECTED_EXCEPTIONS
            or report.get('tail_candidate_sha256') != EXPECTED_CANDIDATE_SHA256
            or report.get('tail_exceptions_sha256') != EXPECTED_EXCEPTIONS_SHA256
            or report.get('archive_manifest_sha256')
            != EXPECTED_ARCHIVE_MANIFEST_SHA256
            or report.get('composed_manifest_sha256') != EXPECTED_MANIFEST_SHA256
            or hashlib.sha256(raw_manifest).hexdigest() != EXPECTED_MANIFEST_SHA256):
        raise ValueError('Pinned composed 1-minute source changed')
    rows = [json.loads(line) for line in raw_manifest.splitlines()]
    identities = [(row.get('market'), row.get('code')) for row in rows]
    tail = {(row['market'], row['code']): row for row in tail_details}
    if (len(rows) != EXPECTED_IDENTITIES or identities != sorted(set(identities))
            or set(identities) != set(archive) or set(identities) != set(tail)):
        raise ValueError('Composed 1-minute identity scope changed')
    coverage = Counter()
    by_market = Counter()
    archive_rows = tail_rows = exceptions = 0
    for row in rows:
        if set(row) != MANIFEST_FIELDS:
            raise ValueError('Unexpected composed-manifest fields')
        key = (row['market'], row['code'])
        saved = archive[key]
        current = tail[key]
        expected_state = ('COMPOSED' if saved['status'] == 'SCANNED' and current['rows']
                          else 'ARCHIVE_ONLY' if saved['status'] == 'SCANNED'
                          else 'TDX_ONLY_RETAINED' if current['rows'] else 'UNAVAILABLE')
        expected = dict(
            coverage=expected_state,
            archive_status=saved['status'], archive_rows=int(saved['rows']),
            archive_first=saved['first'], archive_last=saved['last'],
            archive_sha256=saved['source_sha256'],
            tail_status=current['status'], tail_rows=int(current['rows']),
            tail_first=current['first'], tail_last=current['last'],
            archive_ohlc_exceptions=int(saved['exception_rows']),
            tail_ohlc_exceptions=int(current['ohlc_exception_rows']))
        if any(row[name] != value for name, value in expected.items()):
            raise ValueError('Composed manifest differs from pinned components')
        coverage[row['coverage']] += 1
        rows_for_identity = int(row['archive_rows']) + int(row['tail_rows'])
        by_market[row['market']] += rows_for_identity
        archive_rows += int(row['archive_rows'])
        tail_rows += int(row['tail_rows'])
        exceptions += (int(row['archive_ohlc_exceptions'])
                       + int(row['tail_ohlc_exceptions']))
    if (coverage != EXPECTED_COVERAGE or archive_rows != EXPECTED_ARCHIVE_ROWS
            or tail_rows != EXPECTED_TAIL_ROWS or sum(by_market.values()) != EXPECTED_ROWS
            or exceptions != EXPECTED_EXCEPTIONS):
        raise ValueError('Composed 1-minute totals changed')
    return rows, dict(sorted(by_market.items()))


def load_source():
    report = json.loads((SOURCE / 'report.json').read_text(encoding='utf-8'))
    raw_manifest = (SOURCE / 'manifest.jsonl').read_bytes()
    archive = load_archive_manifest()
    _, tail_details, _, _ = load_tail_snapshot()
    return validate_composed(report, raw_manifest, archive, tail_details)


def schema(db, table):
    return db.rows("SELECT engine,create_table_query,uuid FROM system.tables "
                   "WHERE database='hku_data' AND name='" + table + "'")


def columns(db, table):
    return [(row['name'], row['type']) for row in db.rows(
        "SELECT name,type FROM system.columns WHERE database='hku_data' AND `table`='"
        + table + "' ORDER BY position")]


def validate_table(db, table, expected_uuid=None):
    definition = schema(db, table)
    if (len(definition) != 1 or definition[0]['engine'] != 'MergeTree'
            or columns(db, table) != COLUMNS
            or 'PARTITION BY (market, toYear(date) - (toYear(date) % 10))'
            not in definition[0]['create_table_query']
            or 'ORDER BY (market, code, date)' not in definition[0]['create_table_query']
            or (expected_uuid is not None and definition[0]['uuid'] != expected_uuid)):
        raise ValueError('Unexpected schema for hku_data.' + table)
    mutations = db.rows("SELECT count() AS n FROM system.mutations WHERE database='hku_data' "
                        "AND `table`='" + table + "' AND NOT is_done")
    if len(mutations) != 1 or int(mutations[0]['n']):
        raise ValueError('Pending mutation on hku_data.' + table)
    return definition[0]


def target_scope(db, table, keys):
    if table not in (LIVE_TABLE, STAGE_TABLE):
        raise ValueError('Unsafe 1-minute index table')
    query = ("SELECT market,count() AS rows,uniqExact(tuple(code,date)) AS unique_keys "
             "FROM hku_data." + table + " WHERE (market,code) IN "
             + target_filter(keys) + " GROUP BY market ORDER BY market")
    rows = db.rows(query, target_scan=table == LIVE_TABLE)
    result = {market: 0 for market in ('BJ', 'SH', 'SZ')}
    for row in rows:
        if row['market'] not in result or int(row['rows']) != int(row['unique_keys']):
            raise ValueError('Duplicate or unexpected target index rows')
        result[row['market']] = int(row['rows'])
    return result


def capacity(db, source_rows):
    parts = db.rows("SELECT sum(rows) AS rows,sum(bytes_on_disk) AS bytes "
                    "FROM system.parts WHERE database='hku_data' AND `table`='min_k' "
                    "AND active")
    disks = db.rows("SELECT name,path,free_space,total_space FROM system.disks ORDER BY name")
    if len(parts) != 1 or not disks:
        raise ValueError('ClickHouse capacity metadata unavailable')
    existing_rows = int(parts[0]['rows'])
    existing_bytes = int(parts[0]['bytes'])
    if existing_rows <= 0 or existing_bytes <= 0:
        raise ValueError('Existing min_k storage ratio unavailable')
    bytes_per_row = existing_bytes / existing_rows
    estimated_one_copy = math.ceil(source_rows * bytes_per_row * 1.25)
    estimated_peak = estimated_one_copy * 2
    default = [row for row in disks if row['name'] == 'default']
    if len(default) != 1:
        raise ValueError('ClickHouse default disk is unavailable')
    free = int(default[0]['free_space'])
    return dict(existing_rows=existing_rows, existing_bytes=existing_bytes,
                estimated_bytes_per_row=round(bytes_per_row, 3),
                estimated_one_copy_bytes=estimated_one_copy,
                estimated_peak_bytes=estimated_peak,
                default_disk_free_bytes=free,
                capacity_headroom_bytes=free - estimated_peak,
                disks=disks)


def console(report):
    names = ('status', 'production_writes', 'source_rows', 'source_rows_by_market',
             'coverage', 'live_rows_by_market', 'stage_table_exists',
             'stage_rows_by_market', 'estimated_one_copy_bytes',
             'estimated_peak_bytes', 'default_disk_free_bytes',
             'capacity_headroom_bytes', 'report_directory')
    output = {name: report[name] for name in names if name in report}
    if 'error' in report:
        output['error'] = report['error']
    print(json.dumps(output, ensure_ascii=False, indent=2), flush=True)


def main():
    CONTROL.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='run_', dir=CONTROL))
    os.chmod(out, 0o755)
    report = dict(status='STARTED', production_writes=False,
                  report_directory=str(out))
    try:
        _, by_market = load_source()
        auth = json.loads(subprocess.check_output(
            ['sudo', '-n', 'python3', '-c', READER], text=True))
        db = MinuteDB(auth)
        keys, identity_hash = source_identity(db)
        if identity_hash != EXPECTED_IDENTITY_SHA256:
            raise ValueError('Live index identity scope changed')
        if db.rows('SELECT timezone() AS tz')[0]['tz'] != 'Asia/Shanghai':
            raise ValueError('ClickHouse timezone changed')
        validate_table(db, LIVE_TABLE, LIVE_UUID)
        live = target_scope(db, LIVE_TABLE, keys)
        stage_definition = schema(db, STAGE_TABLE)
        stage = {market: 0 for market in ('BJ', 'SH', 'SZ')}
        if stage_definition:
            validate_table(db, STAGE_TABLE)
            stage = target_scope(db, STAGE_TABLE, keys)
            total = int(db.rows('SELECT count() AS n FROM hku_data.'
                                + STAGE_TABLE)[0]['n'])
            if total != sum(stage.values()):
                raise ValueError('Staging table contains rows outside index scope')
        storage = capacity(db, EXPECTED_ROWS)
        if storage['capacity_headroom_bytes'] <= 0:
            raise ValueError('Insufficient ClickHouse disk headroom for stage and publish')
        if any(live.values()):
            raise ValueError('Live 1-minute index scope is no longer empty')
        report.update(
            status='INDEX_1MIN_IMPORT_PREFLIGHT_VERIFIED_NO_WRITES',
            source_rows=EXPECTED_ROWS, source_rows_by_market=by_market,
            coverage=dict(sorted(EXPECTED_COVERAGE.items())),
            live_rows_by_market=live,
            stage_table_exists=bool(stage_definition), stage_rows_by_market=stage,
            **{name: storage[name] for name in (
                'existing_rows', 'existing_bytes', 'estimated_bytes_per_row',
                'estimated_one_copy_bytes', 'estimated_peak_bytes',
                'default_disk_free_bytes', 'capacity_headroom_bytes')},
            disks=storage['disks'])
    except Exception as exc:
        report.update(status='INDEX_1MIN_IMPORT_PREFLIGHT_STOPPED',
                      error=str(exc)[:500])
        raise
    finally:
        durable_json(out / 'report.json', report)
        console(report)


if __name__ == '__main__':
    main()
